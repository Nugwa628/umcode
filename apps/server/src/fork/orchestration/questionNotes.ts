import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { requestBubble } from "./bubbleQueue.ts";
import { linkOf } from "./context.ts";
import { MAX_WALK_HOPS } from "./membershipCache.ts";
import type { AnsweredRow, QuestionRow } from "./questionStore.ts";
import { liveRoleView } from "./roles/store.ts";
import { OrchStore, type MemberRow, type OutboxRow } from "./store.ts";

const CONTEXT_CUT = 1_500;

export interface QuestionTarget {
  readonly threadId: string;
  readonly depth: number;
}

const live = Effect.fn("OrchQuestions.live")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(threadId))
    .pipe(Effect.orElseSucceed(() => null));
  return shell !== null && shell.deletedAt === null;
});

/** The asker's parent, or the nearest ancestor of the same root that still exists; null when nobody above can answer. */
export const targetOf = Effect.fn("OrchQuestions.targetOf")(function* (
  asker: Pick<MemberRow, "parentThreadId" | "rootThreadId">,
) {
  const store = yield* OrchStore;
  let cursor = asker.parentThreadId;
  for (let hops = 0; hops < MAX_WALK_HOPS; hops++) {
    if (cursor === asker.rootThreadId) {
      const mode = yield* store.getMode(cursor);
      const open = mode !== null && mode.enabled && mode.deletedAt === null;
      return open && (yield* live(cursor))
        ? ({ threadId: cursor, depth: 0 } as QuestionTarget)
        : null;
    }
    const row = yield* store.getMember(cursor);
    if (row === null || row.rootThreadId !== asker.rootThreadId) return null;
    if (row.deletedAt === null && (yield* live(cursor))) {
      return { threadId: cursor, depth: row.depth } as QuestionTarget;
    }
    cursor = row.parentThreadId;
  }
  return null;
});

const escalationLine = (targetDepth: number): string =>
  targetDepth >= 2
    ? "If you cannot answer it, escalate it with t3_orch_question escalate; never ask the user."
    : targetDepth === 1
      ? "If it needs a decision you don't have, escalate it to root with t3_orch_question escalate. Ask the owner directly only for an owner-only decision root cannot make."
      : "If only the owner can decide it, ask the owner (prefer t3_orch_plan decision_add when a plan is active, else chat), then answer.";

const cut = (text: string, max: number): string =>
  text.length <= max ? text : `${text.slice(0, max - 1)}…`;

export const askNote = (
  row: Pick<QuestionRow, "questionId" | "question" | "context" | "options" | "blocking">,
  asker: { readonly threadId: string; readonly depth: number; readonly roleLabel: string | null },
  targetDepth: number,
): string =>
  [
    `[Umcode] Child ${linkOf(asker.threadId)} (${asker.roleLabel ?? "agent"}, depth ${asker.depth}) asks you (question ${row.questionId}, ${row.blocking ? "blocking" : "non-blocking"}):`,
    row.question,
    ...(row.context === null || row.context === ""
      ? []
      : [`Context: ${cut(row.context, CONTEXT_CUT)}`]),
    ...(row.options.length === 0
      ? []
      : [
          `Options: ${row.options
            .map(
              (option, index) =>
                `${index + 1}) ${option.label}${option.detail === undefined ? "" : ` - ${option.detail}`}`,
            )
            .join(" ")}`,
        ]),
    `Answer with t3_orch_question answer questionId ${row.questionId}, from your brief, your decisions and the owner's instructions. ${escalationLine(targetDepth)}`,
  ].join("\n");

export const answerNote = (row: QuestionRow, origin: QuestionRow): string =>
  row.escalatedFrom !== null
    ? `[Umcode] Answer to the question ${row.questionId} you escalated, from ${linkOf(origin.targetThreadId)}: ${row.answer}\nThe child that asked it receives the answer directly; do not forward it.`
    : `[Umcode] Answer to your question ${row.questionId} from ${linkOf(origin.targetThreadId)}: ${row.answer}\nContinue your task with this.`;

export const escalatedNotice = (questionId: string, toThreadId: string): string =>
  `[Umcode] Your question ${questionId} went up to ${linkOf(toThreadId)}; keep to independent work.`;

const retargetedNotice = (questionId: string, toThreadId: string): string =>
  `[Umcode] Your parent is gone; question ${questionId} went to ${linkOf(toThreadId)}.`;

const unanswerableNote = (questionId: string): string =>
  `[Umcode] Question ${questionId} cannot be answered: nobody above you is left to answer it. Proceed on the most conservative assumption and state it in your summary.`;

export const roleLabelOf = (member: MemberRow | null): string | null =>
  liveRoleView(member?.roleSlug ?? null)?.label ?? null;

/** Re-checks every parent whose child just had a question close, so a held hand-up can run. */
export const bubbleForClosed = Effect.fn("OrchQuestions.bubbleForClosed")(function* (
  rows: ReadonlyArray<QuestionRow>,
) {
  const store = yield* OrchStore;
  for (const asker of new Set(rows.map((row) => row.askerThreadId))) {
    const member = yield* store.getMember(asker).pipe(Effect.orElseSucceed(() => null));
    if (member !== null) requestBubble(member.parentThreadId);
  }
});

/** Moves a question whose target is gone to the next live ancestor once, then closes it as unanswerable; returns the notes to send. */
export const retargetQuestion = Effect.fn("OrchQuestions.retarget")(function* (row: QuestionRow) {
  const store = yield* OrchStore;
  const asker = yield* store.getMember(row.askerThreadId);
  const target = asker === null || row.retargeted ? null : yield* targetOf(asker);
  if (asker === null || target === null || target.threadId === row.targetThreadId) {
    const closed: ReadonlyArray<AnsweredRow> = yield* store.questions.markUnanswerable({
      questionId: row.questionId,
      reason: "nobody above can answer",
      textFor: (entry) => unanswerableNote(entry.questionId),
    });
    yield* bubbleForClosed(closed.map((entry) => entry.row));
    return closed.map((entry) => entry.outbox);
  }
  const moved = yield* store.questions.retarget({
    questionId: row.questionId,
    targetThreadId: target.threadId,
    noteText: askNote(
      row,
      { threadId: asker.threadId, depth: asker.depth, roleLabel: roleLabelOf(asker) },
      target.depth,
    ),
    noticeText: retargetedNotice(row.questionId, target.threadId),
  });
  return moved._tag === "Moved" ? [moved.outbox, moved.notice] : ([] as ReadonlyArray<OutboxRow>);
});
