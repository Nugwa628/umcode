/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { formatRelativeTime } from "./deckState";
import { QUESTION_MARK_CLASS } from "./questionTone";
import { isWaitingOnParent, oldestAskerOf, questionChipLabel } from "./questionsLogic";
import type { TreeNode } from "./wire";

const CHIP_CLASS =
  "shrink-0 rounded-full bg-secondary px-1.5 py-0.5 text-3xs leading-none text-muted-foreground";

/** A `?` on a node that is waiting on its parent, in the awaiting-question purple; never animated. */
export function WaitingOnParentMark({
  node,
  titleOf,
}: {
  readonly node: TreeNode;
  readonly titleOf: (threadId: string) => string;
}) {
  if (!isWaitingOnParent(node)) return null;
  const open = node.openQuestion ?? null;
  const label =
    open === null
      ? "Waiting on parent"
      : `Asked ${titleOf(open.toThreadId)} · ${formatRelativeTime(open.createdAt) ?? "now"}`;
  return (
    <SharedTooltipTrigger
      render={
        <span
          role="img"
          aria-label={label}
          data-umcode-waiting-on-parent
          className={`inline-flex size-3.5 shrink-0 items-center justify-center rounded-full border font-semibold text-3xs leading-none ${QUESTION_MARK_CLASS}`}
        />
      }
      side="top"
      label={label}
    >
      ?
    </SharedTooltipTrigger>
  );
}

/** Open questions children aimed at this node; a click focuses the oldest asker. */
export function QuestionsFromChildrenChip({
  node,
  tree,
  onFocusAsker,
}: {
  readonly node: TreeNode;
  readonly tree: ReadonlyArray<TreeNode>;
  readonly onFocusAsker: (threadId: string) => void;
}) {
  const count = node.questionsToAnswer ?? 0;
  if (count <= 0) return null;
  const label = questionChipLabel(count);
  const asker = oldestAskerOf(tree, node.threadId);
  if (asker === undefined) {
    return (
      <span data-umcode-questions-chip className={CHIP_CLASS}>
        {label}
      </span>
    );
  }
  return (
    <button
      type="button"
      data-umcode-questions-chip
      aria-label={`${label}: focus ${asker.title}`}
      className={`${CHIP_CLASS} hover:text-foreground`}
      onClick={() => onFocusAsker(asker.threadId)}
    >
      {label}
    </button>
  );
}
