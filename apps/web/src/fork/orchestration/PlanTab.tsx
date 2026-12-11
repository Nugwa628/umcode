/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { settlePromise } from "@t3tools/client-runtime/state/runtime";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import {
  AuthOrchestrationOperateScope,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import {
  AlertTriangleIcon,
  ArchiveIcon,
  CheckCircle2Icon,
  ChevronRightIcon,
  ExternalLinkIcon,
  GitBranchIcon,
  ListTreeIcon,
  RotateCcwIcon,
  XIcon,
} from "lucide-react";
import {
  type CSSProperties,
  type ReactNode,
  useId,
  useLayoutEffect,
  useRef,
  useState,
} from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Checkbox } from "~/components/ui/checkbox";
import { Input } from "~/components/ui/input";
import { Textarea } from "~/components/ui/textarea";
import { getLocalStorageItem, setLocalStorageItem } from "~/hooks/useLocalStorage";
import { useSideThreadTrigger } from "~/hooks/useSideThreadTrigger";
import { readLocalApi } from "~/localApi";
import { observeResize } from "~/lib/observeResize";
import { openSideThread } from "~/lib/sideChatPane";
import { cn } from "~/lib/utils";
import { useEnvironmentScope } from "~/state/session";
import { buildThreadRouteParams } from "~/threadRoutes";
import type { PlanMutation } from "./client";
import {
  archivePlanAtom,
  planAtom,
  reopenPlanDecisionAtom,
  resolvePlanDecisionNow,
  resolvePlanDecisionsBatchNow,
  setPlanReviewAtom,
} from "./clientAtoms";
import { NodeGraphCanvas } from "./NodeGraphCanvas";
import {
  buildPlanTree,
  hideDonePlanView,
  layoutPlanDag,
  planCardChips,
  planCompletion,
  planChipWidth,
  planNodeTone,
  type PlanCardChip,
  planStatusLabel,
  hasApprovedActivePlanWork,
  readyPlanNodeIds,
  PLAN_CARD_CHIP_GAP,
  PLAN_CARD_PILL_HEIGHT,
  PLAN_DAG_HORIZONTAL_MIN_WIDTH,
  PLAN_NODE_HEIGHT,
  PLAN_NODE_WIDTH,
  visibleTreeRows,
} from "./planDag";
import { QUESTION_LABEL_STYLE, QUESTION_LEFT_BORDER_CLASS } from "./questionTone";
import type {
  DecisionAnswerInput,
  DecisionView,
  FindingView,
  GateView,
  PlanHeader,
  PlanNodeId,
  PlanNodeKind,
  PlanNodeStatus,
  PlanNodeView,
  PlanReviewView,
  PlanView,
  ResolveDecisionsBatchItem,
  ValidationIssue,
} from "./planWire";

const PLAN_VIEWS = ["tree", "dag"] as const;
type PlanViewMode = (typeof PLAN_VIEWS)[number];
const PLAN_VIEW_STORAGE_KEY = "umcode:orch:plan-view";
const PlanViewModeSchema = Schema.Literals(PLAN_VIEWS);

const NAME_CLIP = 24;
const clipText = (value: string, max = NAME_CLIP) =>
  value.length > max ? `${value.slice(0, max - 1)}…` : value;

function readPlanViewMode(): PlanViewMode {
  try {
    return getLocalStorageItem(PLAN_VIEW_STORAGE_KEY, PlanViewModeSchema) ?? "dag";
  } catch {
    return "dag";
  }
}

function writePlanViewMode(mode: PlanViewMode) {
  try {
    setLocalStorageItem(PLAN_VIEW_STORAGE_KEY, mode, PlanViewModeSchema);
  } catch {
    // Storage may be blocked; keep the choice in session state only.
  }
}

const PLAN_HIDE_DONE_STORAGE_KEY = "umcode:orch:plan-hide-done";

function readPlanHideDone(): boolean {
  try {
    return getLocalStorageItem(PLAN_HIDE_DONE_STORAGE_KEY, Schema.Boolean) ?? true;
  } catch {
    return true;
  }
}

function writePlanHideDone(hideDone: boolean) {
  try {
    setLocalStorageItem(PLAN_HIDE_DONE_STORAGE_KEY, hideDone, Schema.Boolean);
  } catch {
    // Storage may be blocked; keep the choice in session state only.
  }
}

const NODE_STATUS_VARIANT: Record<
  Exclude<PlanNodeStatus, "running">,
  "secondary" | "success" | "error" | "warning"
> = {
  pending: "secondary",
  done: "success",
  failed: "error",
  blocked: "warning",
};

const RUNNING_LABEL_STYLE = { "--label": "var(--color-orange-500)" } as CSSProperties;

function NodeStatusBadge({ node, ready }: { node: PlanNodeView; ready: boolean }) {
  const label = planStatusLabel(node, ready);
  if (node.status === "running") {
    return (
      <Badge size="sm" variant="label" style={RUNNING_LABEL_STYLE}>
        {label}
      </Badge>
    );
  }
  if (node.kind === "decision" && node.status === "pending") {
    return (
      <Badge size="sm" variant="label" style={QUESTION_LABEL_STYLE}>
        {label}
      </Badge>
    );
  }
  return (
    <Badge
      size="sm"
      variant={node.status === "pending" && ready ? "default" : NODE_STATUS_VARIANT[node.status]}
    >
      {label}
    </Badge>
  );
}

const NODE_KIND_LABEL: Record<PlanNodeKind, string> = {
  seam: "seam",
  lane: "lane",
  build: "build",
  review: "review",
  decision: "decision",
  hotfix: "hotfix",
  milestone: "milestone",
};

const FINDING_SEVERITY_VARIANT: Record<
  FindingView["severity"],
  "error" | "warning" | "info" | "secondary"
> = {
  P0: "error",
  P1: "warning",
  P2: "info",
  info: "secondary",
};

function useOpenPlanThread(
  shown: ScopedThreadRef,
  panelRef: ScopedThreadRef,
  onOpenThread: ((threadId: string) => void) | undefined,
) {
  const trigger = useSideThreadTrigger();
  const navigate = useNavigate();
  return (threadId: string) =>
    onOpenThread !== undefined
      ? { onClick: () => onOpenThread(threadId) }
      : trigger((intent) =>
          openSideThread({
            threadRef: scopeThreadRef(shown.environmentId, threadId as ThreadId),
            panelRef,
            intent,
            navigate: (target) =>
              void navigate({
                to: "/$environmentId/$threadId",
                params: buildThreadRouteParams(target),
              }),
          }),
        );
}

type OpenPlanThread = ReturnType<typeof useOpenPlanThread>;

function resolveCollisionPairs(
  issue: ValidationIssue,
  nodeById: ReadonlyMap<PlanNodeId, PlanNodeView>,
): ReadonlyArray<string> {
  if (issue.patterns === undefined || issue.patterns.length === 0) return [];
  const firstNode = issue.nodeIds[0] === undefined ? undefined : nodeById.get(issue.nodeIds[0]);
  const secondNode = issue.nodeIds[1] === undefined ? undefined : nodeById.get(issue.nodeIds[1]);
  return issue.patterns.map(([firstIdx, secondIdx]) => {
    const left = firstNode?.ownedFiles[firstIdx] ?? `#${firstIdx}`;
    const right = secondNode?.ownedFiles[secondIdx] ?? `#${secondIdx}`;
    return `${left} ↔ ${right}`;
  });
}

function formatConflictMessage(
  result: Extract<PlanMutation<unknown>, { readonly _tag: "Conflict" }>,
): string {
  const parts: Array<string> = [result.message];
  if (result.prerequisites !== undefined && result.prerequisites.length > 0) {
    const waiting = result.prerequisites
      .filter((prereq) => prereq.status !== "done")
      .map((prereq) => `${prereq.nodeId} (${prereq.status})`);
    if (waiting.length > 0) parts.push(`Waiting on: ${waiting.join(", ")}.`);
  }
  if (result.affected !== undefined && result.affected.length > 0) {
    parts.push(`Affected nodes: ${result.affected.join(", ")}.`);
  }
  return parts.join(" ");
}

const short = (sha: string) => sha.slice(0, 12);

function workspaceBasename(path: string): string {
  const parts = path.split(/[\\/]/).filter((part) => part.length > 0);
  return parts[parts.length - 1] ?? path;
}

function formatBaseStatus(node: PlanNodeView, shared: boolean): string | null {
  if (node.ownedFiles.length === 0) return null;
  if (node.baseSource === "unknown") return "Base unknown: supply an explicit baseRef";
  if (
    (node.baseSource === "prepared" || node.baseSource === "manual") &&
    node.baseCommitSha !== null
  ) {
    const base = `base ${short(node.baseCommitSha)} (${node.baseSource})`;
    if (!shared) return base;
    const tree = node.stamp?.baseTree;
    return `${base} · base tree${tree ? ` ${short(tree)}` : ""}`;
  }
  if (
    !node.worktreeBound &&
    node.baseSource === null &&
    (node.launchAttemptId !== null || node.status === "running")
  ) {
    return shared
      ? "Base pending: workspace snapshot still being prepared"
      : "Base pending: worktree still being prepared";
  }
  return null;
}

type AnswerDraft =
  | { readonly kind: "none" }
  | { readonly kind: "option"; readonly optionId: string; readonly note: string }
  | { readonly kind: "custom"; readonly text: string };

interface DecisionDraft {
  readonly revision: number;
  readonly answer: AnswerDraft;
  readonly deferLinkedFindings: boolean;
}

interface BatchFeedback {
  readonly planId: PlanHeader["planId"];
  readonly message: string;
  readonly affectedNodes: ReadonlyArray<string>;
}

const EMPTY_ANSWER_DRAFT: AnswerDraft = { kind: "none" };

const decisionDraftKey = (planId: string, decisionId: string) => `${planId}:${decisionId}`;

let busyTokenSeq = 0;

const nextBatchBusyToken = (planId: PlanHeader["planId"]) => `${planId}:${++busyTokenSeq}`;

const nextSingleBusyToken = (
  planId: PlanHeader["planId"],
  decisionId: DecisionView["decisionId"],
  revision: number,
) => `${planId}:${decisionId}:${revision}:${++busyTokenSeq}`;

function hasSetPrefix(values: ReadonlySet<string>, prefix: string): boolean {
  for (const value of values) {
    if (value.startsWith(prefix)) return true;
  }
  return false;
}

function updateTokenSet(
  current: ReadonlySet<string>,
  token: string,
  busy: boolean,
): ReadonlySet<string> {
  if (busy) {
    if (current.has(token)) return current;
    const next = new Set(current);
    next.add(token);
    return next;
  }
  if (!current.has(token)) return current;
  const next = new Set(current);
  next.delete(token);
  return next;
}

function emptyDecisionDraft(revision: number): DecisionDraft {
  return { revision, answer: EMPTY_ANSWER_DRAFT, deferLinkedFindings: false };
}

function buildDecisionAnswerInput(
  decision: DecisionView,
  answer: AnswerDraft,
): DecisionAnswerInput | null {
  if (answer.kind === "option") {
    if (!decision.options.some((option) => option.id === answer.optionId)) return null;
    return {
      kind: "option",
      optionId: answer.optionId,
      ...(answer.note.trim().length > 0 ? { note: answer.note } : {}),
    };
  }
  if (answer.kind === "custom" && answer.text.trim().length > 0) {
    return { kind: "custom", text: answer.text };
  }
  return null;
}

function nonEmptyText(value: string | null | undefined): string | null {
  return value !== undefined && value !== null && value.trim().length > 0 ? value : null;
}

function BatchFeedbackBanner({ feedback }: { readonly feedback: BatchFeedback }) {
  return (
    <div
      role="status"
      data-umcode-plan-decisions-batch-error
      className="flex flex-col gap-1 rounded-md border border-destructive/30 bg-destructive/8 px-2.5 py-2 text-xs text-destructive-foreground"
    >
      <p>{feedback.message}</p>
      {feedback.affectedNodes.length > 0 ? (
        <div className="flex flex-wrap gap-1">
          {feedback.affectedNodes.map((nodeId) => (
            <Badge key={nodeId} size="sm" variant="error">
              {nodeId}
            </Badge>
          ))}
        </div>
      ) : null}
    </div>
  );
}

function PendingDecisionCard({
  planId,
  rootThreadId,
  decision,
  findingById,
  canOperate,
  draft,
  batchBusy,
  singleBusy,
  onDraftChange,
  onClearDraft,
  onBusyChange,
}: {
  readonly planId: PlanHeader["planId"];
  readonly rootThreadId: string;
  readonly decision: DecisionView;
  readonly findingById: ReadonlyMap<string, FindingView>;
  readonly canOperate: boolean;
  readonly draft: DecisionDraft;
  readonly batchBusy: boolean;
  readonly singleBusy: boolean;
  readonly onDraftChange: (updater: (current: DecisionDraft) => DecisionDraft) => void;
  readonly onClearDraft: () => void;
  readonly onBusyChange: (token: string, busy: boolean) => void;
}) {
  const [error, setError] = useState<string | null>(null);
  const [affectedNodes, setAffectedNodes] = useState<ReadonlyArray<string>>([]);

  const { answer, deferLinkedFindings } = draft;
  const isBusy = singleBusy || batchBusy;
  const supersedesId = nonEmptyText(decision.supersedesDecisionId);
  const contextText = nonEmptyText(decision.context);
  const incompletePrereqs = decision.prerequisites.filter((prereq) => prereq.status !== "done");
  const selectedOption =
    answer.kind === "option"
      ? decision.options.find((option) => option.id === answer.optionId)
      : undefined;
  const payloadAnswer = buildDecisionAnswerInput(decision, answer);
  const canSubmit = payloadAnswer !== null;

  const submit = async () => {
    if (!canOperate || isBusy || payloadAnswer === null) return;
    const busyToken = nextSingleBusyToken(planId, decision.decisionId, decision.revision);
    onBusyChange(busyToken, true);
    setError(null);
    setAffectedNodes([]);
    const result = await resolvePlanDecisionNow({
      threadId: rootThreadId,
      planId,
      decisionId: decision.decisionId,
      request: {
        expectedRevision: decision.revision,
        answer: payloadAnswer,
        deferLinkedFindings: decision.linkedFindingIds.length > 0 ? deferLinkedFindings : false,
      },
    });
    onBusyChange(busyToken, false);
    switch (result._tag) {
      case "Done":
        onClearDraft();
        return;
      case "Stale":
        setError("Changed elsewhere; reloaded.");
        return;
      case "NotFound":
        setError("This decision no longer exists.");
        return;
      case "Conflict":
        setAffectedNodes(result.affected ?? []);
        setError(formatConflictMessage(result));
        return;
      case "Invalid":
      case "Forbidden":
      case "Failed":
        setError(result.message);
        return;
    }
  };

  return (
    <li
      data-umcode-plan-decision={decision.decisionId}
      data-umcode-decision-status="pending"
      className={cn(
        "flex flex-col gap-2 rounded-md border border-l-4 p-2.5 text-sm",
        QUESTION_LEFT_BORDER_CLASS,
      )}
    >
      <div className="flex items-start gap-1.5">
        <Badge size="sm" variant="label" style={QUESTION_LABEL_STYLE}>
          {decision.decisionId}
        </Badge>
        <div className="flex min-w-0 flex-1 flex-col gap-1">
          {supersedesId === null ? null : (
            <div className="flex flex-wrap items-center gap-1">
              <Badge size="sm" variant="outline" data-umcode-decision-followup={supersedesId}>
                Follow-up to {supersedesId}
              </Badge>
            </div>
          )}
          <span className="min-w-0 break-words font-medium">{decision.question}</span>
        </div>
      </div>

      {contextText === null ? null : (
        <div
          data-umcode-decision-context={decision.decisionId}
          className="rounded-sm bg-muted/50 px-2 py-1.5 text-xs text-muted-foreground whitespace-pre-wrap break-words"
        >
          {contextText}
        </div>
      )}

      {decision.prerequisites.length > 0 ? (
        <div className="flex flex-col gap-1">
          <div className="flex flex-wrap items-center gap-1">
            <span className="text-xs text-muted-foreground">Prerequisites:</span>
            {decision.prerequisites.map((prereq) => (
              <Badge
                key={prereq.nodeId}
                size="sm"
                variant={
                  prereq.status === "running"
                    ? "label"
                    : prereq.status === "done"
                      ? "success"
                      : "warning"
                }
                style={prereq.status === "running" ? RUNNING_LABEL_STYLE : undefined}
              >
                {prereq.nodeId}: {prereq.status}
              </Badge>
            ))}
          </div>
          {incompletePrereqs.length > 0 ? (
            <p className="text-xs text-muted-foreground" data-umcode-decision-prereq-note>
              {incompletePrereqs.map((prereq) => prereq.nodeId).join(", ")} still in progress.
              Resolving delivers your answer now; downstream nodes wait until prerequisites finish.
            </p>
          ) : null}
        </div>
      ) : null}

      {decision.linkedFindingIds.length > 0 ? (
        <div className="flex flex-col gap-1.5">
          <div className="flex flex-wrap items-center gap-1">
            <span className="text-xs text-muted-foreground">Linked findings:</span>
            {decision.linkedFindingIds.map((findingId) => {
              const found = findingById.get(findingId);
              return found === undefined ? (
                <span
                  key={findingId}
                  data-umcode-linked-finding={findingId}
                  data-umcode-missing-finding="true"
                  className="inline-flex items-center rounded-sm border border-dashed px-1.5 py-0.5 text-2xs text-muted-foreground"
                >
                  {findingId} (unavailable)
                </span>
              ) : (
                <Badge
                  key={findingId}
                  size="sm"
                  variant={FINDING_SEVERITY_VARIANT[found.severity]}
                  data-umcode-linked-finding={findingId}
                >
                  {found.findingId} · {found.severity}: {clipText(found.summary, 40)}
                </Badge>
              );
            })}
          </div>
          {canOperate ? (
            <label className="flex items-center gap-1.5 text-xs">
              <Checkbox
                checked={deferLinkedFindings}
                disabled={isBusy}
                onCheckedChange={(next) =>
                  onDraftChange((current) => ({ ...current, deferLinkedFindings: next === true }))
                }
              />
              <span>Defer linked findings ({decision.linkedFindingIds.join(", ")})</span>
            </label>
          ) : null}
        </div>
      ) : null}

      {decision.options.length > 0 ? (
        <div
          role="group"
          aria-label={`Options for ${decision.decisionId}`}
          className="flex flex-wrap gap-1.5"
        >
          {decision.options.map((option) => {
            const selected = answer.kind === "option" && answer.optionId === option.id;
            return (
              <Button
                key={option.id}
                type="button"
                size="sm-multiline"
                variant={selected ? "default" : "outline"}
                className="max-w-full justify-start"
                aria-pressed={selected}
                disabled={!canOperate || isBusy}
                onClick={() =>
                  onDraftChange((current) => ({
                    ...current,
                    answer:
                      current.answer.kind === "option" && current.answer.optionId === option.id
                        ? EMPTY_ANSWER_DRAFT
                        : {
                            kind: "option",
                            optionId: option.id,
                            note: current.answer.kind === "option" ? current.answer.note : "",
                          },
                  }))
                }
              >
                <span className="min-w-0 max-w-full wrap-anywhere text-left text-xs">
                  {option.label}
                </span>
              </Button>
            );
          })}
        </div>
      ) : null}

      {canOperate && answer.kind === "option" ? (
        <Input
          size="sm"
          aria-label={`Option note for ${decision.decisionId}`}
          placeholder="Optional note for selected option…"
          disabled={isBusy}
          value={answer.note}
          onChange={(event) => {
            const nextNote = event.target.value;
            onDraftChange((current) =>
              current.answer.kind === "option"
                ? { ...current, answer: { ...current.answer, note: nextNote } }
                : current,
            );
          }}
        />
      ) : null}

      {canOperate ? (
        <Textarea
          size="sm"
          rows={2}
          aria-label={`Custom answer for ${decision.decisionId}`}
          placeholder="Write a custom answer…"
          disabled={isBusy}
          value={answer.kind === "custom" ? answer.text : ""}
          onChange={(event) => {
            const nextText = event.target.value;
            onDraftChange((current) => ({
              ...current,
              answer:
                nextText.length === 0 ? EMPTY_ANSWER_DRAFT : { kind: "custom", text: nextText },
            }));
          }}
        />
      ) : null}

      {canOperate ? (
        <div className="flex flex-wrap items-center gap-2">
          <Button
            type="button"
            size="xs"
            disabled={isBusy || !canSubmit}
            onClick={() => void submit()}
          >
            Resolve
          </Button>
          {answer.kind === "option" ? (
            <span className="min-w-0 break-words text-xs text-muted-foreground">
              Option: {selectedOption?.label ?? answer.optionId}
            </span>
          ) : answer.kind === "custom" ? (
            <span className="text-xs text-muted-foreground">Custom answer</span>
          ) : null}
        </div>
      ) : null}

      {error === null ? null : (
        <div role="status" className="flex flex-col gap-1 text-xs text-destructive-foreground">
          <p>{error}</p>
          {affectedNodes.length > 0 ? (
            <div className="flex flex-wrap gap-1">
              {affectedNodes.map((nodeId) => (
                <Badge key={nodeId} size="sm" variant="error">
                  {nodeId}
                </Badge>
              ))}
            </div>
          ) : null}
        </div>
      )}
    </li>
  );
}

function ResolvedDecisionCard({
  planId,
  rootThreadId,
  decision,
  canOperate,
}: {
  readonly planId: PlanHeader["planId"];
  readonly rootThreadId: string;
  readonly decision: DecisionView;
  readonly canOperate: boolean;
}) {
  const reopenDecision = useAtomSet(reopenPlanDecisionAtom, { mode: "promiseExit" });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [affectedNodes, setAffectedNodes] = useState<ReadonlyArray<string>>([]);
  const supersedesId = nonEmptyText(decision.supersedesDecisionId);
  const contextText = nonEmptyText(decision.context);

  const reopen = async () => {
    if (!canOperate) return;
    setBusy(true);
    setError(null);
    setAffectedNodes([]);
    const exit = await reopenDecision({
      threadId: rootThreadId,
      planId,
      decisionId: decision.decisionId,
      request: { expectedRevision: decision.revision },
    });
    setBusy(false);
    if (Exit.isFailure(exit)) {
      setError("Could not reach the server.");
      return;
    }
    const result = exit.value;
    switch (result._tag) {
      case "Done":
        return;
      case "Stale":
        setError("Changed elsewhere; reloaded.");
        return;
      case "NotFound":
        setError("This decision no longer exists.");
        return;
      case "Conflict":
        setAffectedNodes(result.affected ?? []);
        setError(formatConflictMessage(result));
        return;
      case "Invalid":
      case "Forbidden":
      case "Failed":
        setError(result.message);
        return;
    }
  };

  return (
    <li
      data-umcode-plan-decision={decision.decisionId}
      data-umcode-decision-status="resolved"
      className="flex flex-col gap-1.5 rounded-md border p-2 text-xs"
    >
      <div className="flex items-start gap-1.5">
        <Badge size="sm" variant="success">
          {decision.decisionId}
        </Badge>
        <div className="flex min-w-0 flex-1 flex-col gap-1">
          {supersedesId === null ? null : (
            <div className="flex flex-wrap items-center gap-1">
              <Badge size="sm" variant="outline" data-umcode-decision-followup={supersedesId}>
                Follow-up to {supersedesId}
              </Badge>
            </div>
          )}
          <span className="min-w-0 break-words font-medium text-sm">{decision.question}</span>
        </div>
        {canOperate ? (
          <Button
            type="button"
            size="xs"
            variant="outline"
            disabled={busy}
            aria-label={`Reopen ${decision.decisionId}`}
            onClick={() => void reopen()}
          >
            <RotateCcwIcon aria-hidden />
            Reopen
          </Button>
        ) : null}
      </div>
      {decision.answer === null ? null : (
        <p className="break-words text-muted-foreground">
          {decision.optionId === null ? null : (
            <span className="font-medium text-foreground">[{decision.optionId}] </span>
          )}
          {decision.answer}
          {decision.answerTruncated ? " (truncated)" : ""}
        </p>
      )}
      {contextText === null ? null : (
        <details data-umcode-decision-context={decision.decisionId} className="min-w-0 text-xs">
          <summary className="cursor-pointer select-none text-muted-foreground hover:text-foreground">
            Context
          </summary>
          <p className="mt-1 rounded-sm bg-muted/50 px-2 py-1.5 text-muted-foreground whitespace-pre-wrap break-words">
            {contextText}
          </p>
        </details>
      )}
      {decision.deferredFindingIds.length > 0 ? (
        <p className="text-muted-foreground">
          Deferred findings: {decision.deferredFindingIds.join(", ")}
        </p>
      ) : null}
      {error === null ? null : (
        <div role="status" className="flex flex-col gap-1 text-xs text-destructive-foreground">
          <p>{error}</p>
          {affectedNodes.length > 0 ? (
            <div className="flex flex-wrap gap-1" data-umcode-reopen-affected>
              {affectedNodes.map((nodeId) => (
                <Badge key={nodeId} size="sm" variant="error">
                  {nodeId}
                </Badge>
              ))}
            </div>
          ) : null}
        </div>
      )}
    </li>
  );
}

function GateIssueList({
  issues,
  severity,
  nodeById,
}: {
  readonly issues: ReadonlyArray<ValidationIssue>;
  readonly severity: "error" | "warning";
  readonly nodeById: ReadonlyMap<PlanNodeId, PlanNodeView>;
}) {
  if (issues.length === 0) return null;
  return (
    <ul className="flex flex-col gap-1">
      {issues.map((issue) => {
        const pairs = resolveCollisionPairs(issue, nodeById);
        return (
          <li
            key={issue.key}
            data-umcode-gate-issue={issue.code}
            className="flex flex-col gap-0.5 rounded-sm border px-2 py-1 text-xs"
          >
            <div className="flex flex-wrap items-center gap-1">
              <Badge size="sm" variant={severity === "error" ? "error" : "warning"}>
                {issue.code}
              </Badge>
              {issue.nodeIds.length > 0 ? (
                <span className="font-mono text-2xs text-muted-foreground">
                  {issue.nodeIds.join(", ")}
                </span>
              ) : null}
              {issue.interface === undefined ? null : (
                <Badge size="sm" variant="outline">
                  {issue.interface}
                </Badge>
              )}
            </div>
            <span>{issue.detail}</span>
            {pairs.length > 0 ? (
              <span
                className="font-mono text-2xs text-muted-foreground"
                data-umcode-collision-patterns
              >
                {pairs.join("; ")}
              </span>
            ) : null}
          </li>
        );
      })}
    </ul>
  );
}

function GateAndFindingsBar({
  gate,
  findings,
  openP0,
  nodeById,
}: {
  readonly gate: GateView;
  readonly findings: ReadonlyArray<FindingView>;
  readonly openP0: number;
  readonly nodeById: ReadonlyMap<PlanNodeId, PlanNodeView>;
}) {
  const [issuesToggle, setIssuesToggle] = useState<boolean | null>(null);
  const issuesOpen = issuesToggle ?? !gate.valid;
  let openCount = 0;
  let assignedCount = 0;
  let closedCount = 0;
  let deferredCount = 0;
  for (const finding of findings) {
    switch (finding.status) {
      case "open":
        openCount += 1;
        break;
      case "assigned":
        assignedCount += 1;
        break;
      case "verified_closed":
        closedCount += 1;
        break;
      case "owner_deferred":
        deferredCount += 1;
        break;
    }
  }
  const hasIssues = gate.errors.length > 0 || gate.warnings.length > 0;
  return (
    <div className="flex flex-col gap-2 rounded-md border p-2 text-xs">
      <div className="flex flex-wrap items-center gap-1.5" data-umcode-plan-gate>
        {gate.valid ? (
          <Badge size="sm" variant="success">
            <CheckCircle2Icon aria-hidden />
            Gate-1 valid
          </Badge>
        ) : (
          <Badge size="sm" variant="error">
            <AlertTriangleIcon aria-hidden />
            Gate-1: {gate.totalErrors} {gate.totalErrors === 1 ? "error" : "errors"}
          </Badge>
        )}
        {gate.totalWarnings > 0 ? (
          <Badge size="sm" variant="warning">
            {gate.totalWarnings} {gate.totalWarnings === 1 ? "warning" : "warnings"}
          </Badge>
        ) : null}
        {gate.truncated ? (
          <Badge size="sm" variant="warning" data-umcode-gate-truncated="true">
            Truncated
          </Badge>
        ) : null}
        {hasIssues ? (
          <button
            type="button"
            aria-expanded={issuesOpen}
            className="ml-auto inline-flex items-center gap-0.5 text-muted-foreground hover:text-foreground"
            onClick={() => setIssuesToggle(!issuesOpen)}
          >
            <ChevronRightIcon
              aria-hidden
              className={cn("size-3 transition-transform", issuesOpen && "rotate-90")}
            />
            {issuesOpen ? "Hide issues" : "Show issues"}
          </button>
        ) : null}
      </div>

      {hasIssues && issuesOpen ? (
        <div className="flex flex-col gap-1.5">
          <GateIssueList issues={gate.errors} severity="error" nodeById={nodeById} />
          <GateIssueList issues={gate.warnings} severity="warning" nodeById={nodeById} />
        </div>
      ) : null}

      <div className="flex flex-wrap items-center gap-1.5" data-umcode-plan-findings>
        <span className="text-muted-foreground">Findings:</span>
        <Badge size="sm" variant={openCount > 0 ? "warning" : "secondary"}>
          Open {openCount}
        </Badge>
        <Badge size="sm" variant={assignedCount > 0 ? "info" : "secondary"}>
          Assigned {assignedCount}
        </Badge>
        <Badge size="sm" variant="success">
          Closed {closedCount}
        </Badge>
        <Badge size="sm" variant="outline">
          Deferred {deferredCount}
        </Badge>
        {openP0 > 0 ? (
          <Badge size="sm" variant="error">
            {openP0} P0
          </Badge>
        ) : null}
      </div>
    </div>
  );
}

const PLAN_CHIP_NEUTRAL = { rect: "fill-transparent stroke-border", text: "fill-muted-foreground" };
const PLAN_CHIP_TONE: Record<
  PlanCardChip["key"],
  { readonly rect: string; readonly text: string }
> = {
  findings: { rect: "fill-warning/15", text: "fill-warning-foreground" },
  review: { rect: "fill-warning/10 stroke-warning/40", text: "fill-warning-foreground" },
  compacted: { rect: "fill-success/15", text: "fill-success-foreground" },
  slot: PLAN_CHIP_NEUTRAL,
  resource: PLAN_CHIP_NEUTRAL,
  files: PLAN_CHIP_NEUTRAL,
};

const PLAN_DAG_ORIENTATION_HYSTERESIS_PX = 24;
const PLAN_DAG_CONTROLS_BAR_HEIGHT = 36;

function PlanDagGraph({
  planView,
  readyNodeIds,
  hideDone,
  selectedNodeId,
  openFindingsByNode,
  onSelectNode,
  fullscreenAside,
}: {
  readonly planView: PlanView;
  readonly readyNodeIds: ReadonlySet<PlanNodeId>;
  readonly hideDone: boolean;
  readonly selectedNodeId: PlanNodeId | null;
  readonly openFindingsByNode: ReadonlyMap<PlanNodeId, number>;
  readonly onSelectNode: (nodeId: PlanNodeId) => void;
  readonly fullscreenAside?: ReactNode;
}) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [orientation, setOrientation] = useState<"horizontal" | "vertical">("vertical");
  const markerId = useId();

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- observes container width for vertical vs horizontal DAG layout
  useLayoutEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const update = () => {
      const nextWidth = container.getBoundingClientRect().width;
      setOrientation((current) => {
        if (current === "horizontal") {
          return nextWidth < PLAN_DAG_HORIZONTAL_MIN_WIDTH - PLAN_DAG_ORIENTATION_HYSTERESIS_PX
            ? "vertical"
            : "horizontal";
        }
        return nextWidth >= PLAN_DAG_HORIZONTAL_MIN_WIDTH ? "horizontal" : "vertical";
      });
    };
    update();
    return observeResize(container, update);
  }, []);

  const layout = layoutPlanDag(planView, orientation);

  return (
    <div ref={containerRef} className="flex w-full min-w-0 flex-col gap-2">
      {layout.hasCycles ? (
        <p className="text-xs text-warning-foreground" data-umcode-plan-cycle-notice>
          Cycle detected; back-edges shown dashed.
        </p>
      ) : null}
      {layout.nodes.length === 0 ? (
        <p className="text-xs text-muted-foreground">No nodes in this plan yet.</p>
      ) : (
        <NodeGraphCanvas
          variant="embedded"
          label="Plan dependency graph canvas"
          resetKey={`${planView.plan?.planId ?? ""}:${layout.orientation}:${hideDone ? "hide" : "all"}`}
          fitAnchor={layout.orientation === "vertical" ? { x: 0.5, y: 0 } : { x: 0, y: 0.5 }}
          content={{ width: layout.width, height: layout.height }}
          fullscreenAside={fullscreenAside}
          className="overflow-hidden rounded-lg border border-border/60"
          style={{
            height: Math.min(Math.max(layout.height + PLAN_DAG_CONTROLS_BAR_HEIGHT, 240), 560),
          }}
        >
          <svg
            role="img"
            aria-label="Plan dependency graph"
            width={layout.width}
            height={layout.height}
            viewBox={`0 0 ${layout.width} ${layout.height}`}
            data-orientation={layout.orientation}
            className="max-w-none text-muted-foreground"
          >
            <defs>
              <marker
                id={markerId}
                viewBox="0 0 10 10"
                refX="9"
                refY="5"
                markerWidth="7"
                markerHeight="7"
                orient="auto-start-reverse"
              >
                <path d="M0 0 L10 5 L0 10 z" fill="currentColor" />
              </marker>
            </defs>
            {layout.edges.map((edge) => (
              <path
                key={edge.id}
                d={edge.path}
                fill="none"
                stroke="currentColor"
                strokeWidth={1.5}
                strokeDasharray={edge.isBackEdge ? "4 3" : undefined}
                markerEnd={`url(#${markerId})`}
                data-umcode-plan-edge={edge.isBackEdge ? "back" : "forward"}
              />
            ))}
            {layout.nodes.map((placed) => {
              const { node } = placed;
              const selected = selectedNodeId === node.nodeId;
              const ready = readyNodeIds.has(node.nodeId);
              const tone = planNodeTone(node.status, node.kind, ready);
              const openCount = openFindingsByNode.get(node.nodeId) ?? 0;
              const statusLabel = planStatusLabel(node, ready);
              const chips = planCardChips(node, statusLabel, openCount);
              let chipX = 12 + planChipWidth(statusLabel) + PLAN_CARD_CHIP_GAP;
              const tooltip = [
                `${node.title} (${node.nodeId})`,
                `${NODE_KIND_LABEL[node.kind]} · ${statusLabel}`,
                ...(node.reviewSlot ? [`slot ${node.reviewSlot}`] : []),
                ...(node.exclusiveResource ? [`resource ${node.exclusiveResource}`] : []),
                ...(openCount > 0 ? [`${openCount} open findings`] : []),
                ...(node.compactedCount === undefined
                  ? []
                  : [`${node.compactedCount} compacted done nodes`]),
                ...(node.reviewPending === true && node.status !== "done"
                  ? ["pending review"]
                  : []),
              ].join("\n");
              return (
                <g
                  key={node.nodeId}
                  transform={`translate(${placed.x} ${placed.y})`}
                  data-umcode-plan-dag-node={node.nodeId}
                  data-umcode-plan-dag-ready={ready ? "true" : undefined}
                  data-node-graph-node=""
                  role="button"
                  tabIndex={0}
                  aria-label={`${node.title} (${node.kind}, ${statusLabel})`}
                  className="cursor-pointer outline-none"
                  onClick={() => onSelectNode(node.nodeId)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter" || event.key === " ") {
                      event.preventDefault();
                      onSelectNode(node.nodeId);
                    }
                  }}
                >
                  <title>{tooltip}</title>
                  <rect
                    width={PLAN_NODE_WIDTH}
                    height={PLAN_NODE_HEIGHT}
                    rx={10}
                    className="fill-background"
                    data-umcode-plan-node-backing
                  />
                  <rect
                    width={PLAN_NODE_WIDTH}
                    height={PLAN_NODE_HEIGHT}
                    rx={10}
                    className={cn(tone.card, selected && "stroke-primary")}
                    strokeWidth={selected ? 2 : 1}
                  />
                  <rect
                    x={0}
                    y={10}
                    width={3}
                    height={PLAN_NODE_HEIGHT - 20}
                    rx={1.5}
                    className={tone.accent}
                    data-umcode-plan-node-accent={ready ? "ready" : node.status}
                  />
                  <text x={12} y={21} fontSize={12} fontWeight={600} className="fill-foreground">
                    {clipText(node.title, 21)}
                  </text>
                  <text x={12} y={35} fontSize={10} className="fill-muted-foreground">
                    {clipText(`${NODE_KIND_LABEL[node.kind]} · ${node.nodeId}`, 26)}
                  </text>
                  <rect
                    x={12}
                    y={42}
                    width={planChipWidth(statusLabel)}
                    height={PLAN_CARD_PILL_HEIGHT}
                    rx={PLAN_CARD_PILL_HEIGHT / 2}
                    className={tone.pill}
                  />
                  <text
                    x={12 + planChipWidth(statusLabel) / 2}
                    y={53}
                    fontSize={10}
                    fontWeight={600}
                    textAnchor="middle"
                    className={tone.pillText}
                    data-umcode-plan-node-status
                  >
                    {statusLabel}
                  </text>
                  {chips.map((chip) => {
                    const x = chipX;
                    chipX += chip.width + PLAN_CARD_CHIP_GAP;
                    return (
                      <g key={chip.key} data-umcode-plan-node-chip={chip.key}>
                        <rect
                          x={x}
                          y={42}
                          width={chip.width}
                          height={PLAN_CARD_PILL_HEIGHT}
                          rx={PLAN_CARD_PILL_HEIGHT / 2}
                          className={PLAN_CHIP_TONE[chip.key].rect}
                        />
                        <text
                          x={x + chip.width / 2}
                          y={53}
                          fontSize={10}
                          textAnchor="middle"
                          className={PLAN_CHIP_TONE[chip.key].text}
                        >
                          {chip.text}
                        </text>
                      </g>
                    );
                  })}
                </g>
              );
            })}
          </svg>
        </NodeGraphCanvas>
      )}
    </div>
  );
}

function PlanTreeList({
  planView,
  readyNodeIds,
  collapsed,
  selectedNodeId,
  openFindingsByNode,
  onToggleCollapse,
  onSelectNode,
  openThread,
}: {
  readonly planView: PlanView;
  readonly readyNodeIds: ReadonlySet<PlanNodeId>;
  readonly collapsed: ReadonlySet<string>;
  readonly selectedNodeId: PlanNodeId | null;
  readonly openFindingsByNode: ReadonlyMap<PlanNodeId, number>;
  readonly onToggleCollapse: (nodeId: string) => void;
  readonly onSelectNode: (nodeId: PlanNodeId) => void;
  readonly openThread: OpenPlanThread;
}) {
  const tree = buildPlanTree(planView);
  const rows = visibleTreeRows(tree, collapsed);

  if (rows.length === 0) {
    return <p className="text-xs text-muted-foreground">No nodes in this plan yet.</p>;
  }

  return (
    <div className="flex flex-col gap-1.5">
      {tree.hasCycles ? (
        <p className="text-xs text-warning-foreground" data-umcode-plan-cycle-notice>
          Cycle detected in plan dependencies.
        </p>
      ) : null}
      <ul role="tree" aria-label="Plan nodes" className="flex flex-col gap-1">
        {rows.map((row) => {
          const { node } = row;
          const openCount = openFindingsByNode.get(node.nodeId) ?? 0;
          const selected = selectedNodeId === node.nodeId;
          const ready = readyNodeIds.has(node.nodeId);
          return (
            <li
              key={row.key}
              role="treeitem"
              aria-level={row.depth + 1}
              aria-expanded={row.hasChildren ? !row.isCollapsed : undefined}
              aria-selected={selected}
              data-umcode-plan-node={node.nodeId}
              data-umcode-plan-tree-row={row.key}
              className={cn(
                "flex items-center gap-1 rounded-md border px-1.5 py-1 text-xs",
                selected && "border-primary bg-accent/40",
                row.isRef && "opacity-75",
              )}
              style={{ marginLeft: `${Math.min(row.depth, 6) * 12}px` }}
            >
              {row.hasChildren ? (
                <button
                  type="button"
                  className="inline-flex size-4 shrink-0 items-center justify-center text-muted-foreground hover:text-foreground"
                  aria-label={row.isCollapsed ? `Expand ${node.title}` : `Collapse ${node.title}`}
                  onClick={() => onToggleCollapse(row.nodeId)}
                >
                  <ChevronRightIcon
                    aria-hidden
                    className={cn("size-3.5 transition-transform", !row.isCollapsed && "rotate-90")}
                  />
                </button>
              ) : (
                <span className="size-4 shrink-0" aria-hidden />
              )}

              <button
                type="button"
                aria-pressed={selected}
                className="flex min-w-0 flex-1 flex-wrap items-center gap-1.5 text-left"
                onClick={() => onSelectNode(node.nodeId)}
              >
                <Badge size="sm" variant="outline">
                  {NODE_KIND_LABEL[node.kind]}
                </Badge>
                <NodeStatusBadge node={node} ready={ready} />
                <span className="min-w-0 truncate font-medium text-sm">{node.title}</span>
                {node.reviewSlot ? (
                  <Badge size="sm" variant="outline" data-umcode-node-slot={node.nodeId}>
                    slot {node.reviewSlot}
                  </Badge>
                ) : null}
                {node.exclusiveResource ? (
                  <Badge size="sm" variant="outline" data-umcode-node-resource={node.nodeId}>
                    resource {node.exclusiveResource}
                  </Badge>
                ) : null}
                {row.isCycleRef ? (
                  <Badge size="sm" variant="warning">
                    ↻ cycle
                  </Badge>
                ) : row.isRef ? (
                  <Badge size="sm" variant="secondary">
                    ref
                  </Badge>
                ) : null}
                {node.ownedFiles.length > 0 ? (
                  <Badge size="sm" variant="secondary" data-umcode-node-files={node.nodeId}>
                    {node.ownedFiles.length} {node.ownedFiles.length === 1 ? "file" : "files"}
                  </Badge>
                ) : null}
                {openCount > 0 ? (
                  <Badge size="sm" variant="warning" data-umcode-node-findings={node.nodeId}>
                    {openCount} open
                  </Badge>
                ) : null}
                {node.compactedCount === undefined ? null : (
                  <Badge size="sm" variant="success" data-umcode-node-compacted={node.nodeId}>
                    ✓ {node.compactedCount}
                  </Badge>
                )}
                {node.reviewPending === true && node.status !== "done" ? (
                  <Badge size="sm" variant="warning" data-umcode-node-review-pending={node.nodeId}>
                    review
                  </Badge>
                ) : null}
              </button>

              {node.threadId === null ? null : (
                <button
                  type="button"
                  aria-label={`Open thread for ${node.title}`}
                  data-umcode-node-thread={node.threadId}
                  className="inline-flex shrink-0 items-center gap-0.5 rounded-sm border px-1.5 py-0.5 text-2xs text-muted-foreground hover:bg-accent/50 hover:text-foreground"
                  {...openThread(node.threadId)}
                >
                  <ExternalLinkIcon aria-hidden className="size-3" />
                  <span>Thread</span>
                </button>
              )}
            </li>
          );
        })}
      </ul>
    </div>
  );
}

function NodeDetailDrawer({
  node,
  ready,
  shared,
  ambientFiles,
  findings,
  gateIssues,
  nodeById,
  openThread,
  onClose,
}: {
  readonly node: PlanNodeView;
  readonly ready: boolean;
  readonly shared: boolean;
  readonly ambientFiles: ReadonlyArray<string>;
  readonly findings: ReadonlyArray<FindingView>;
  readonly gateIssues: ReadonlyArray<ValidationIssue>;
  readonly nodeById: ReadonlyMap<PlanNodeId, PlanNodeView>;
  readonly openThread: OpenPlanThread;
  readonly onClose: () => void;
}) {
  const baseLine = formatBaseStatus(node, shared);
  const attestedSha = node.attestedSha ?? null;
  return (
    <section
      aria-label="Node details"
      data-umcode-plan-drawer={node.nodeId}
      className="flex flex-col gap-2.5 rounded-md border bg-muted/20 p-2.5 text-xs"
    >
      <div className="flex items-start gap-1.5">
        <div className="flex min-w-0 flex-1 flex-col gap-1">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="font-medium text-sm">{node.title}</span>
            <Badge size="sm" variant="outline">
              {NODE_KIND_LABEL[node.kind]}
            </Badge>
            <NodeStatusBadge node={node} ready={ready} />
            {node.reviewSlot ? (
              <Badge size="sm" variant="outline" data-umcode-drawer-slot>
                slot {node.reviewSlot}
              </Badge>
            ) : null}
            {node.exclusiveResource ? (
              <Badge size="sm" variant="outline" data-umcode-drawer-resource>
                resource {node.exclusiveResource}
              </Badge>
            ) : null}
            {node.reviewPending === true && node.status !== "done" ? (
              <Badge size="sm" variant="warning" data-umcode-drawer-review-pending>
                Pending review
              </Badge>
            ) : null}
          </div>
          <span className="font-mono text-2xs text-muted-foreground">{node.nodeId}</span>
        </div>
        <Button
          type="button"
          size="icon-xs"
          variant="ghost"
          aria-label="Close node details"
          onClick={onClose}
        >
          <XIcon aria-hidden />
        </Button>
      </div>

      {node.threadId === null ? null : (
        <div className="flex flex-wrap items-center gap-1.5">
          <button
            type="button"
            aria-label={`Open child thread ${node.threadId}`}
            className="inline-flex max-w-full min-w-0 items-center gap-1 rounded-sm border px-2 py-0.5 text-xs hover:bg-accent/50"
            {...openThread(node.threadId)}
          >
            <ExternalLinkIcon aria-hidden className="size-3 shrink-0" />
            <span className="truncate">Open thread ({node.threadId})</span>
          </button>
          {node.threadEnded ? (
            <Badge size="sm" variant="secondary">
              Ended
            </Badge>
          ) : null}
        </div>
      )}

      {node.compactedCount === undefined ? null : (
        <p className="text-muted-foreground" data-umcode-drawer-compacted>
          ✓ {node.compactedCount} completed {node.compactedCount === 1 ? "node" : "nodes"} compacted
          into this milestone.
        </p>
      )}

      {baseLine === null ? null : (
        <p className="font-mono text-2xs text-muted-foreground" data-umcode-drawer-base>
          {baseLine}
        </p>
      )}

      {node.stamp !== null || attestedSha === null ? null : (
        <div className="flex flex-col gap-0.5 rounded-sm border p-2" data-umcode-drawer-attested>
          <span className="font-medium">
            {planCompletion(node) === "adopted" ? "Adopted" : "Completed directly"}
          </span>
          <span className="font-mono text-2xs text-muted-foreground">
            attested {short(attestedSha)}
          </span>
        </div>
      )}

      {node.stamp === null ? null : (
        <div className="flex flex-col gap-0.5 rounded-sm border p-2" data-umcode-drawer-stamp>
          <span className="font-medium">Verified stamp #{node.stamp.stampId}</span>
          <span className="font-mono text-2xs text-muted-foreground">
            {node.stamp.evidenceKind === "tree"
              ? `tree ${short(node.stamp.verifiedHeadSha)} · commit ${
                  node.stamp.verifiedCommitSha ? short(node.stamp.verifiedCommitSha) : "none"
                }`
              : `head ${short(node.stamp.verifiedHeadSha)}`}
            {" · base "}
            {short(node.stamp.baseCommitSha)}
            {node.baseSource === null ? "" : ` (${node.baseSource})`}
            {node.stamp.evidenceKind === "tree" && node.stamp.baseTree
              ? ` · base tree ${short(node.stamp.baseTree)}`
              : ""}
          </span>
          <span className="font-mono text-2xs text-muted-foreground">
            diff {node.stamp.diffHash.slice(0, 12)} · {node.stamp.changedCount} changed · policy r
            {node.stamp.policyRevision}
          </span>
        </div>
      )}

      <div className="flex flex-col gap-1">
        <span className="font-medium">Owned files ({node.ownedFiles.length})</span>
        {node.ownedFiles.length === 0 ? (
          <span className="text-muted-foreground">None</span>
        ) : (
          <ul className="flex flex-col gap-0.5 font-mono text-2xs">
            {node.ownedFiles.map((pattern) => (
              <li key={pattern}>{pattern}</li>
            ))}
          </ul>
        )}
      </div>

      {ambientFiles.length > 0 ? (
        <div className="flex flex-col gap-1" data-umcode-drawer-ambient>
          <span className="font-medium">Ambient files ({ambientFiles.length})</span>
          <ul className="flex flex-col gap-0.5 font-mono text-2xs">
            {ambientFiles.map((pattern) => (
              <li key={pattern}>{pattern}</li>
            ))}
          </ul>
        </div>
      ) : null}

      {node.produces.length > 0 || node.consumes.length > 0 ? (
        <div className="flex flex-col gap-1">
          {node.produces.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1">
              <span className="font-medium">Produces:</span>
              {node.produces.map((iface) => (
                <Badge key={iface} size="sm" variant="outline">
                  {iface}
                </Badge>
              ))}
            </div>
          ) : null}
          {node.consumes.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1">
              <span className="font-medium">Consumes:</span>
              {node.consumes.map((iface) => (
                <Badge key={iface} size="sm" variant="secondary">
                  {iface}
                </Badge>
              ))}
            </div>
          ) : null}
        </div>
      ) : null}

      {node.artifactPath === null ? null : (
        <div className="flex items-center gap-1">
          <span className="font-medium">Artifact:</span>
          <span className="font-mono text-2xs">{node.artifactPath}</span>
        </div>
      )}

      {node.notes === null ? null : (
        <p className="text-muted-foreground">
          {node.notes}
          {node.notesTruncated ? " (truncated)" : ""}
        </p>
      )}

      {findings.length > 0 ? (
        <div className="flex flex-col gap-1">
          <span className="font-medium">Linked findings ({findings.length})</span>
          <ul className="flex flex-col gap-1">
            {findings.map((finding) => (
              <li key={finding.findingId} className="flex flex-wrap items-center gap-1">
                <Badge size="sm" variant={FINDING_SEVERITY_VARIANT[finding.severity]}>
                  {finding.findingId} · {finding.severity}
                </Badge>
                <Badge size="sm" variant="outline">
                  {finding.status}
                </Badge>
                <span>{finding.summary}</span>
              </li>
            ))}
          </ul>
        </div>
      ) : null}

      {gateIssues.length > 0 ? (
        <div className="flex flex-col gap-1">
          <span className="font-medium">Gate-1 issues ({gateIssues.length})</span>
          <GateIssueList issues={gateIssues} severity="error" nodeById={nodeById} />
        </div>
      ) : null}
    </section>
  );
}

const REVIEW_NOTE_PREFIX = {
  rejected: "Spec-reviewer findings:",
  changed: "Changed after review.",
  revoked: "Approval revoked.",
} as const;

const REVIEW_NOTE_CLAMP_CHARS = 320;

function reviewBadge(review: PlanReviewView): {
  readonly label: string;
  readonly variant: "error" | "warning" | "info" | "success" | "outline";
} {
  switch (review.state) {
    case "unreviewed":
      return review.reason === "rejected"
        ? { label: "Changes requested", variant: "error" }
        : { label: "Unreviewed", variant: "warning" };
    case "in_review":
      return { label: "In review", variant: "info" };
    case "approved":
      return { label: "Approved by spec-reviewer", variant: "success" };
    case "owner_approved":
      return { label: "Approved by owner", variant: "outline" };
  }
}

function PlanReviewBar({
  rootThreadId,
  planId,
  review,
  pendingReview,
  survivingApproval,
  canOperate,
  openThread,
}: {
  readonly rootThreadId: string;
  readonly planId: string;
  readonly review: PlanReviewView;
  readonly pendingReview: number;
  readonly survivingApproval: boolean;
  readonly canOperate: boolean;
  readonly openThread: OpenPlanThread;
}) {
  const setPlanReview = useAtomSet(setPlanReviewAtom, { mode: "promiseExit" });
  const [reviewBusy, setReviewBusy] = useState(false);
  const [reviewError, setReviewError] = useState<string | null>(null);
  const [noteExpanded, setNoteExpanded] = useState(false);

  const badge = reviewBadge(review);
  const approved = review.state === "approved" || review.state === "owner_approved";
  const notePrefix = review.reason === null ? null : REVIEW_NOTE_PREFIX[review.reason];
  const longNote =
    review.note !== null &&
    (review.note.length > REVIEW_NOTE_CLAMP_CHARS || review.note.split("\n").length > 6);

  const send = async (action: "approve" | "revoke") => {
    if (!canOperate || reviewBusy) return;
    if (action === "approve") {
      const api = readLocalApi();
      if (!api) return;
      const confirmed = await settlePromise(() =>
        api.dialogs.confirm(
          `Launch work nodes without a spec-reviewer approval? This covers structural revision ${review.structuralRevision} only.`,
        ),
      );
      if (confirmed._tag === "Failure" || !confirmed.value) return;
    }
    setReviewBusy(true);
    setReviewError(null);
    const exit = await setPlanReview({
      threadId: rootThreadId,
      planId,
      request: {
        action,
        expectedStructuralRevision: review.structuralRevision,
        expectedReviewGeneration: review.reviewGeneration,
      },
    });
    setReviewBusy(false);
    if (Exit.isFailure(exit)) {
      setReviewError("Could not reach the server.");
      return;
    }
    const result = exit.value;
    switch (result._tag) {
      case "Done":
        return;
      case "Stale":
        setReviewError("Plan changed; showing the latest review state.");
        return;
      case "NotFound":
        setReviewError("This plan no longer exists.");
        return;
      case "Conflict":
        setReviewError(formatConflictMessage(result));
        return;
      case "Invalid":
      case "Forbidden":
      case "Failed":
        setReviewError(result.message);
        return;
    }
  };

  return (
    <section
      aria-label="Plan review"
      data-umcode-plan-review={review.state}
      className="flex flex-col gap-1.5"
    >
      <div className="flex flex-wrap items-center gap-1.5">
        <Badge size="sm" variant={badge.variant}>
          {badge.label}
        </Badge>
        <span className="text-xs text-muted-foreground">rev {review.structuralRevision}</span>
        {pendingReview > 0 ? (
          <Badge size="sm" variant="warning" data-umcode-plan-pending-review>
            {pendingReview} {pendingReview === 1 ? "node" : "nodes"} pending review
          </Badge>
        ) : null}
        {review.reviewerThreadId === null ? null : (
          <span className="inline-flex items-center gap-1 text-xs text-muted-foreground">
            <span>{review.state === "in_review" ? "Reviewer" : "Last reviewer"}</span>
            <button
              type="button"
              aria-label={`Open reviewer thread ${review.reviewerThreadId}`}
              className="inline-flex items-center gap-0.5 rounded-sm border px-1.5 py-0.5 text-2xs hover:bg-accent/50 hover:text-foreground"
              {...openThread(review.reviewerThreadId)}
            >
              <ExternalLinkIcon aria-hidden className="size-3" />
              <span>Thread</span>
            </button>
          </span>
        )}
        {canOperate && !approved ? (
          <Button
            type="button"
            size="xs"
            variant="outline"
            disabled={reviewBusy}
            onClick={() => void send("approve")}
          >
            Approve / Skip review
          </Button>
        ) : null}
        {canOperate && (approved || survivingApproval) ? (
          <Button
            type="button"
            size="xs"
            variant="outline"
            disabled={reviewBusy}
            onClick={() => void send("revoke")}
          >
            Revoke approval
          </Button>
        ) : null}
      </div>
      {notePrefix === null && review.note === null ? null : (
        <div className="text-xs text-muted-foreground">
          <p
            className={cn(
              "whitespace-pre-wrap break-words",
              longNote && !noteExpanded && "line-clamp-6",
            )}
          >
            {notePrefix === null ? null : <span className="font-medium">{notePrefix}</span>}
            {notePrefix !== null && review.note !== null ? " " : null}
            {review.note}
          </p>
          {longNote ? (
            <button
              type="button"
              className="text-xs underline"
              onClick={() => setNoteExpanded((current) => !current)}
            >
              {noteExpanded ? "Show less" : "Show more"}
            </button>
          ) : null}
        </div>
      )}
      {reviewError === null ? null : (
        <p role="status" className="text-xs text-destructive-foreground">
          {reviewError}
        </p>
      )}
    </section>
  );
}

export function PlanTab({
  shown,
  panelRef,
  root,
  onOpenThread,
}: {
  readonly shown: ScopedThreadRef;
  readonly panelRef: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly onOpenThread?: (threadId: string) => void;
}) {
  const key = threadKey(root);
  const planState = useAtomValue(planAtom(key));
  const archivePlan = useAtomSet(archivePlanAtom, { mode: "promiseExit" });
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  const openThread = useOpenPlanThread(shown, panelRef, onOpenThread);

  const [viewMode, setViewModeState] = useState<PlanViewMode>(readPlanViewMode);
  const [hideDone, setHideDoneState] = useState<boolean>(readPlanHideDone);
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(() => new Set());
  const [selectedNodeId, setSelectedNodeId] = useState<PlanNodeId | null>(null);
  const [archiving, setArchiving] = useState(false);
  const [archiveError, setArchiveError] = useState<string | null>(null);
  const [decisionDrafts, setDecisionDrafts] = useState<Readonly<Record<string, DecisionDraft>>>(
    () => ({}),
  );
  const [busySingleDecisions, setBusySingleDecisions] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const [busyBatchSubmissions, setBusyBatchSubmissions] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const [batchFeedbackByPlan, setBatchFeedbackByPlan] = useState<
    Readonly<Record<string, BatchFeedback>>
  >(() => ({}));

  const selectViewMode = (next: PlanViewMode) => {
    setViewModeState(next);
    writePlanViewMode(next);
  };

  const selectHideDone = (next: boolean) => {
    setHideDoneState(next);
    writePlanHideDone(next);
  };

  const toggleCollapsed = (nodeId: string) =>
    setCollapsed((current) => {
      const next = new Set(current);
      if (!next.delete(nodeId)) next.add(nodeId);
      return next;
    });

  const updateDecisionDraft = (
    planId: PlanHeader["planId"],
    decision: DecisionView,
    updater: (current: DecisionDraft) => DecisionDraft,
  ) => {
    const draftKey = decisionDraftKey(planId, decision.decisionId);
    setDecisionDrafts((current) => {
      const existing = current[draftKey];
      const base =
        existing !== undefined && existing.revision === decision.revision
          ? existing
          : emptyDecisionDraft(decision.revision);
      const next = updater(base);
      return {
        ...current,
        [draftKey]: { ...next, revision: decision.revision },
      };
    });
  };

  const clearDecisionDrafts = (
    entries: ReadonlyArray<{ readonly key: string; readonly revision: number }>,
  ) => {
    if (entries.length === 0) return;
    setDecisionDrafts((current) => {
      const dropByKey = new Map(entries.map((entry) => [entry.key, entry.revision]));
      let changed = false;
      const next: Record<string, DecisionDraft> = {};
      for (const [draftKey, draftValue] of Object.entries(current)) {
        if (dropByKey.get(draftKey) === draftValue.revision) {
          changed = true;
        } else {
          next[draftKey] = draftValue;
        }
      }
      return changed ? next : current;
    });
  };

  const setSingleDecisionBusy = (token: string, busy: boolean) =>
    setBusySingleDecisions((current) => updateTokenSet(current, token, busy));

  const setBatchSubmissionBusy = (token: string, busy: boolean) =>
    setBusyBatchSubmissions((current) => updateTokenSet(current, token, busy));

  const clearBatchFeedback = (planId: PlanHeader["planId"]) => {
    setBatchFeedbackByPlan((current) => {
      if (!(planId in current)) return current;
      const next: Record<string, BatchFeedback> = {};
      for (const [id, feedback] of Object.entries(current)) {
        if (id !== planId) next[id] = feedback;
      }
      return next;
    });
  };

  const setPlanBatchFeedback = (feedback: BatchFeedback) => {
    setBatchFeedbackByPlan((current) => ({ ...current, [feedback.planId]: feedback }));
  };

  if (planState === null) {
    return <p className="text-sm text-muted-foreground">Loading…</p>;
  }
  if (planState._tag === "Unsupported") {
    return (
      <div data-umcode-plan-state="unsupported" className="flex flex-col gap-1.5">
        <p className="font-medium text-sm">Plan DAG requires a newer server build.</p>
        <p className="text-xs text-muted-foreground">
          Upgrade the server to view and resolve orchestration plans. Other dock tabs keep working.
        </p>
      </div>
    );
  }
  if (planState._tag === "NotFound") {
    return (
      <p data-umcode-plan-state="not-found" className="text-sm text-muted-foreground">
        This thread is not part of an orchestration.
      </p>
    );
  }

  const planView = planState.data;
  const plan = planView.plan;
  if (plan === null) {
    return (
      <div data-umcode-plan-state="empty" className="flex flex-col gap-1.5">
        <p className="font-medium text-sm">No active plan yet.</p>
        <p className="text-xs text-muted-foreground">
          The coordinator can create a persistent plan DAG with t3_orch_plan.
        </p>
      </div>
    );
  }

  const displayPlan = hideDone ? hideDonePlanView(planView) : planView;
  const hiddenDoneCount = planView.nodes.length - displayPlan.nodes.length;
  const allDoneHidden = displayPlan.nodes.length === 0 && hiddenDoneCount > 0;
  const compactedTotal = planView.counts.compacted ?? 0;
  const readyNodeIds = readyPlanNodeIds(planView);
  const nodeById = new Map<PlanNodeId, PlanNodeView>(
    planView.nodes.map((node) => [node.nodeId, node]),
  );
  const findingById = new Map<string, FindingView>(
    planView.findings.map((finding) => [finding.findingId, finding]),
  );
  const openFindingsByNode = new Map<PlanNodeId, number>();
  for (const finding of planView.findings) {
    if (finding.nodeId !== null && (finding.status === "open" || finding.status === "assigned")) {
      openFindingsByNode.set(finding.nodeId, (openFindingsByNode.get(finding.nodeId) ?? 0) + 1);
    }
  }

  const pendingDecisions = planView.decisions.filter((decision) => decision.status === "pending");
  const resolvedDecisions = planView.decisions.filter((decision) => decision.status === "resolved");
  const readyDraftItems: Array<{
    readonly key: string;
    readonly item: ResolveDecisionsBatchItem;
  }> = [];
  for (const decision of pendingDecisions) {
    const draftKey = decisionDraftKey(plan.planId, decision.decisionId);
    const rawDraft = decisionDrafts[draftKey];
    if (rawDraft === undefined || rawDraft.revision !== decision.revision) continue;
    const answer = buildDecisionAnswerInput(decision, rawDraft.answer);
    if (answer === null) continue;
    readyDraftItems.push({
      key: draftKey,
      item: {
        decisionId: decision.decisionId,
        expectedRevision: decision.revision,
        answer,
        deferLinkedFindings:
          decision.linkedFindingIds.length > 0 ? rawDraft.deferLinkedFindings : false,
      },
    });
  }
  const planBusyPrefix = `${plan.planId}:`;
  const isBatchBusy = hasSetPrefix(busyBatchSubmissions, planBusyPrefix);
  const anySingleBusyForPlan = hasSetPrefix(busySingleDecisions, planBusyPrefix);
  const activeBatchFeedback = batchFeedbackByPlan[plan.planId] ?? null;

  const selectedNode = selectedNodeId === null ? null : (nodeById.get(selectedNodeId) ?? null);
  const selectedNodeFindings =
    selectedNode === null
      ? []
      : planView.findings.filter((finding) => finding.nodeId === selectedNode.nodeId);
  const selectedNodeGateIssues =
    selectedNode === null
      ? []
      : [...planView.gate.errors, ...planView.gate.warnings].filter((issue) =>
          issue.nodeIds.includes(selectedNode.nodeId),
        );

  const handleBatchSubmit = async () => {
    if (!canOperate || isBatchBusy || anySingleBusyForPlan || readyDraftItems.length < 2) return;
    const submittedDrafts = readyDraftItems.map((entry) => ({
      key: entry.key,
      revision: entry.item.expectedRevision,
    }));
    const items = readyDraftItems.map((entry) => entry.item);
    const targetPlanId = plan.planId;
    const batchToken = nextBatchBusyToken(targetPlanId);
    setBatchSubmissionBusy(batchToken, true);
    clearBatchFeedback(targetPlanId);
    const result = await resolvePlanDecisionsBatchNow({
      threadId: root.threadId,
      planId: targetPlanId,
      request: { items },
    });
    setBatchSubmissionBusy(batchToken, false);
    switch (result._tag) {
      case "Done":
        clearDecisionDrafts(submittedDrafts);
        clearBatchFeedback(targetPlanId);
        return;
      case "Stale":
        setPlanBatchFeedback({
          planId: targetPlanId,
          message: "Decisions changed elsewhere; reloaded.",
          affectedNodes: [],
        });
        return;
      case "NotFound":
        setPlanBatchFeedback({
          planId: targetPlanId,
          message: "One or more decisions no longer exist; reloaded.",
          affectedNodes: [],
        });
        return;
      case "Conflict":
        setPlanBatchFeedback({
          planId: targetPlanId,
          message: formatConflictMessage(result),
          affectedNodes: result.affected ?? [],
        });
        return;
      case "Invalid":
      case "Forbidden":
      case "Failed":
        setPlanBatchFeedback({
          planId: targetPlanId,
          message: result.message,
          affectedNodes: [],
        });
        return;
    }
  };

  const handleArchive = async () => {
    if (!canOperate || plan.state !== "active") return;
    setArchiving(true);
    setArchiveError(null);
    const exit = await archivePlan({
      threadId: root.threadId,
      planId: plan.planId,
      request: { expectedRevision: plan.revision },
    });
    setArchiving(false);
    if (Exit.isFailure(exit)) {
      setArchiveError("Could not reach the server.");
      return;
    }
    const result = exit.value;
    switch (result._tag) {
      case "Done":
        return;
      case "Stale":
        setArchiveError("Changed elsewhere; reloaded.");
        return;
      case "NotFound":
        setArchiveError("This plan no longer exists.");
        return;
      case "Conflict":
        setArchiveError(formatConflictMessage(result));
        return;
      case "Invalid":
      case "Forbidden":
      case "Failed":
        setArchiveError(result.message);
        return;
    }
  };

  return (
    <div data-umcode-plan-id={plan.planId} className="flex min-h-0 flex-col gap-3">
      <div className="flex items-start justify-between gap-2">
        <div className="flex min-w-0 flex-1 flex-col gap-0.5">
          <h3 className="truncate font-medium text-sm">{plan.title}</h3>
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="text-xs text-muted-foreground">
              {planView.counts.done}/{planView.nodes.length} done · rev {plan.revision}
            </span>
            {plan.workspace?.mode === "shared" ? (
              <Badge
                size="sm"
                variant="outline"
                title={plan.workspace.path}
                data-umcode-plan-workspace={plan.workspace.path}
              >
                Shared workspace · {workspaceBasename(plan.workspace.path)}
              </Badge>
            ) : null}
          </div>
        </div>
        {canOperate && plan.state === "active" ? (
          <Button
            type="button"
            size="xs"
            variant="outline"
            disabled={archiving}
            onClick={() => void handleArchive()}
          >
            <ArchiveIcon aria-hidden />
            Archive plan
          </Button>
        ) : null}
      </div>

      {archiveError === null ? null : (
        <p role="status" className="text-xs text-destructive-foreground">
          {archiveError}
        </p>
      )}

      {!canOperate ? (
        <p className="text-xs text-muted-foreground">
          Read-only: resolving decisions and archiving plans needs orchestration operate access.
        </p>
      ) : null}

      {pendingDecisions.length > 0 ? (
        <section aria-label="Pending decisions" className="flex flex-col gap-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h4 className="font-medium text-xs text-muted-foreground">
              Pending decisions ({pendingDecisions.length})
            </h4>
            {canOperate && (readyDraftItems.length >= 2 || isBatchBusy) ? (
              <Button
                type="button"
                size="xs"
                disabled={isBatchBusy || anySingleBusyForPlan || readyDraftItems.length < 2}
                data-umcode-plan-decisions-submit-batch
                onClick={() => void handleBatchSubmit()}
              >
                {isBatchBusy ? "Submitting..." : `Submit ${readyDraftItems.length} answers`}
              </Button>
            ) : null}
          </div>
          {activeBatchFeedback === null ? null : (
            <BatchFeedbackBanner feedback={activeBatchFeedback} />
          )}
          <ul className="flex flex-col gap-2">
            {pendingDecisions.map((decision) => {
              const draftKey = decisionDraftKey(plan.planId, decision.decisionId);
              const rawDraft = decisionDrafts[draftKey];
              const draft =
                rawDraft !== undefined && rawDraft.revision === decision.revision
                  ? rawDraft
                  : emptyDecisionDraft(decision.revision);
              const singleBusy = hasSetPrefix(
                busySingleDecisions,
                `${plan.planId}:${decision.decisionId}:${decision.revision}:`,
              );
              return (
                <PendingDecisionCard
                  key={`${plan.planId}/${decision.decisionId}/${decision.revision}`}
                  planId={plan.planId}
                  rootThreadId={root.threadId}
                  decision={decision}
                  findingById={findingById}
                  canOperate={canOperate}
                  draft={draft}
                  batchBusy={isBatchBusy}
                  singleBusy={singleBusy}
                  onDraftChange={(updater) => updateDecisionDraft(plan.planId, decision, updater)}
                  onClearDraft={() =>
                    clearDecisionDrafts([{ key: draftKey, revision: decision.revision }])
                  }
                  onBusyChange={setSingleDecisionBusy}
                />
              );
            })}
          </ul>
        </section>
      ) : activeBatchFeedback === null ? null : (
        <BatchFeedbackBanner feedback={activeBatchFeedback} />
      )}

      {plan.review === undefined ? null : (
        <PlanReviewBar
          rootThreadId={root.threadId}
          planId={plan.planId}
          review={plan.review}
          pendingReview={planView.counts.pendingReview ?? 0}
          survivingApproval={
            planView.counts.pendingReview !== undefined && hasApprovedActivePlanWork(planView)
          }
          canOperate={canOperate}
          openThread={openThread}
        />
      )}

      <GateAndFindingsBar
        gate={planView.gate}
        findings={planView.findings}
        openP0={planView.counts.openFindings.p0}
        nodeById={nodeById}
      />

      <div className="flex items-center justify-between gap-2">
        <div role="group" aria-label="Plan view" className="flex gap-1">
          <button
            type="button"
            aria-pressed={viewMode === "tree"}
            className={cn(
              "inline-flex items-center gap-1 rounded-md px-2 py-0.5 text-xs",
              viewMode === "tree"
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => selectViewMode("tree")}
          >
            <ListTreeIcon aria-hidden className="size-3" />
            Tree
          </button>
          <button
            type="button"
            aria-pressed={viewMode === "dag"}
            className={cn(
              "inline-flex items-center gap-1 rounded-md px-2 py-0.5 text-xs",
              viewMode === "dag"
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => selectViewMode("dag")}
          >
            <GitBranchIcon aria-hidden className="size-3" />
            DAG
          </button>
        </div>
        <div className="flex flex-wrap items-center justify-end gap-1.5">
          {hideDone && hiddenDoneCount > 0 && !allDoneHidden ? (
            <button
              type="button"
              aria-label={`Show ${hiddenDoneCount} done ${hiddenDoneCount === 1 ? "node" : "nodes"}`}
              data-umcode-plan-done-rollup
              className="inline-flex items-center rounded-full border border-success/40 bg-success/10 px-2 py-0.5 text-xs text-success-foreground hover:bg-success/15"
              onClick={() => selectHideDone(false)}
            >
              ✓ {hiddenDoneCount} done{compactedTotal > 0 ? ` (${compactedTotal} compacted)` : ""}
            </button>
          ) : null}
          <button
            type="button"
            aria-pressed={hideDone}
            data-umcode-plan-hide-done
            className={cn(
              "inline-flex items-center rounded-md px-2 py-0.5 text-xs",
              hideDone
                ? "bg-accent text-accent-foreground"
                : "text-muted-foreground hover:bg-accent/50",
            )}
            onClick={() => selectHideDone(!hideDone)}
          >
            Hide done
          </button>
          <span className="text-xs text-muted-foreground">
            {displayPlan.nodes.length} {displayPlan.nodes.length === 1 ? "node" : "nodes"}
          </span>
        </div>
      </div>

      {allDoneHidden ? (
        <div
          data-umcode-plan-all-done
          className="flex flex-wrap items-center gap-2 rounded-md border border-dashed p-3 text-xs text-muted-foreground"
        >
          <CheckCircle2Icon aria-hidden className="size-4 text-success-foreground" />
          <span>
            All {hiddenDoneCount} {hiddenDoneCount === 1 ? "node is" : "nodes are"} done and hidden.
          </span>
          <Button type="button" size="xs" variant="outline" onClick={() => selectHideDone(false)}>
            Show {hiddenDoneCount} done {hiddenDoneCount === 1 ? "node" : "nodes"}
          </Button>
        </div>
      ) : viewMode === "tree" ? (
        <PlanTreeList
          planView={displayPlan}
          readyNodeIds={readyNodeIds}
          collapsed={collapsed}
          selectedNodeId={selectedNode?.nodeId ?? null}
          openFindingsByNode={openFindingsByNode}
          onToggleCollapse={toggleCollapsed}
          onSelectNode={(nodeId) =>
            setSelectedNodeId((current) => (current === nodeId ? null : nodeId))
          }
          openThread={openThread}
        />
      ) : (
        <PlanDagGraph
          planView={displayPlan}
          readyNodeIds={readyNodeIds}
          hideDone={hideDone}
          selectedNodeId={selectedNode?.nodeId ?? null}
          openFindingsByNode={openFindingsByNode}
          onSelectNode={(nodeId) =>
            setSelectedNodeId((current) => (current === nodeId ? null : nodeId))
          }
          fullscreenAside={
            selectedNode === null ? undefined : (
              <div className="w-80 max-w-[40vw] p-3">
                <NodeDetailDrawer
                  node={selectedNode}
                  ready={readyNodeIds.has(selectedNode.nodeId)}
                  shared={plan.workspace?.mode === "shared"}
                  ambientFiles={plan.ambientFiles ?? []}
                  findings={selectedNodeFindings}
                  gateIssues={selectedNodeGateIssues}
                  nodeById={nodeById}
                  openThread={openThread}
                  onClose={() => setSelectedNodeId(null)}
                />
              </div>
            )
          }
        />
      )}

      {selectedNode === null ? null : (
        <NodeDetailDrawer
          node={selectedNode}
          ready={readyNodeIds.has(selectedNode.nodeId)}
          shared={plan.workspace?.mode === "shared"}
          ambientFiles={plan.ambientFiles ?? []}
          findings={selectedNodeFindings}
          gateIssues={selectedNodeGateIssues}
          nodeById={nodeById}
          openThread={openThread}
          onClose={() => setSelectedNodeId(null)}
        />
      )}

      {resolvedDecisions.length > 0 ? (
        <section aria-label="Resolved decisions" className="flex flex-col gap-2">
          <h4 className="font-medium text-xs text-muted-foreground">
            Resolved decisions ({resolvedDecisions.length})
          </h4>
          <ul className="flex flex-col gap-2">
            {resolvedDecisions.map((decision) => (
              <ResolvedDecisionCard
                key={`${plan.planId}/${decision.decisionId}/${decision.revision}`}
                planId={plan.planId}
                rootThreadId={root.threadId}
                decision={decision}
                canOperate={canOperate}
              />
            ))}
          </ul>
        </section>
      ) : null}
    </div>
  );
}
