import type { TreeNode } from "./wire";

const PARENT_BOUND_MIN_DEPTH = 2;

/** A native user_input from depth 2 down already routes to the parent, so only the parent sees it as a question. */
export const isParentBoundInput = (node: TreeNode): boolean =>
  node.pendingRequestKind === "user_input" && node.depth >= PARENT_BOUND_MIN_DEPTH;

/** Whether the owner must act: approvals at any depth, user input from the root and depth 1 only. */
export function needsOwnerInput(node: TreeNode): boolean {
  const kind = node.pendingRequestKind;
  if (kind === undefined) return node.status === "input" || node.pendingQuestion;
  if (kind === null) return false;
  return kind === "approval" || node.depth < PARENT_BOUND_MIN_DEPTH;
}

/** True when the node is waiting on its parent: it asked a question, or its native input goes to the parent. */
export const isWaitingOnParent = (node: TreeNode): boolean =>
  (node.openQuestion ?? null) !== null || isParentBoundInput(node);

/** True when the node is blocked on a question: owner input or an answer from its parent. */
export const isAwaitingQuestion = (node: TreeNode): boolean =>
  needsOwnerInput(node) || isWaitingOnParent(node);

/** The member holding the oldest open question aimed at `targetThreadId`. */
export function oldestAskerOf(
  tree: ReadonlyArray<TreeNode>,
  targetThreadId: string,
): TreeNode | undefined {
  let oldest: { readonly node: TreeNode; readonly createdAt: string } | undefined;
  for (const node of tree) {
    const open = node.openQuestion;
    if (open == null || open.toThreadId !== targetThreadId) continue;
    if (oldest === undefined || open.createdAt < oldest.createdAt) {
      oldest = { node, createdAt: open.createdAt };
    }
  }
  return oldest?.node;
}

export const questionChipLabel = (count: number): string =>
  `${count} ${count === 1 ? "question" : "questions"} from children`;
