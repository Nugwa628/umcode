import type { ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { needsAttentionTreeNode } from "./deckState";
import {
  isParentBoundInput,
  isWaitingOnParent,
  needsOwnerInput,
  oldestAskerOf,
  questionChipLabel,
} from "./questionsLogic";
import type { TreeNode } from "./wire";

const node = (id: string, depth: number, over: Partial<TreeNode> = {}): TreeNode => ({
  threadId: id as ThreadId,
  taskId: null,
  parentThreadId: "root" as ThreadId,
  depth,
  kind: depth === 0 ? "root" : "subagent",
  title: id,
  link: `/env/${id}`,
  status: "working",
  providerInstanceId: "codex",
  model: "gpt-5",
  effort: null,
  tokens: { total: 0, unknown: true },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: "2026-01-01T00:00:00.000Z",
  endedAt: null,
  ...over,
});

const asking = (to: string, createdAt: string): NonNullable<TreeNode["openQuestion"]> => ({
  questionId: `q-${createdAt}`,
  toThreadId: to as ThreadId,
  blocking: true,
  createdAt,
});

describe("needsOwnerInput", () => {
  it("keeps an approval at any depth as owner attention", () => {
    const approval = node("deep", 3, {
      status: "input",
      pendingQuestion: true,
      pendingRequestKind: "approval",
    });
    expect(needsOwnerInput(approval)).toBe(true);
    expect(isParentBoundInput(approval)).toBe(false);
  });

  it("sends a native user_input at depth 2 and below to the parent", () => {
    const input = node("l2", 2, {
      status: "input",
      pendingQuestion: true,
      pendingRequestKind: "user_input",
    });
    expect(needsOwnerInput(input)).toBe(false);
    expect(isParentBoundInput(input)).toBe(true);
    expect(isWaitingOnParent(input)).toBe(true);
    expect(needsOwnerInput({ ...input, depth: 4 })).toBe(false);
  });

  it("keeps a native user_input at depth 1 and the root's own input as owner attention", () => {
    const lead = node("l1", 1, {
      status: "input",
      pendingQuestion: true,
      pendingRequestKind: "user_input",
    });
    expect(needsOwnerInput(lead)).toBe(true);
    expect(isWaitingOnParent(lead)).toBe(false);
    expect(needsOwnerInput({ ...lead, depth: 0, kind: "root" })).toBe(true);
  });

  it("treats an open question as parent-bound at every depth, never as owner attention", () => {
    for (const depth of [1, 2, 3]) {
      const asker = node(`a${depth}`, depth, { openQuestion: asking("target", "2026-01-01") });
      expect(needsOwnerInput(asker)).toBe(false);
      expect(isWaitingOnParent(asker)).toBe(true);
      expect(needsAttentionTreeNode(asker)).toBe(false);
    }
  });

  it("falls back to the old reading when an older server omits pendingRequestKind", () => {
    const { pendingRequestKind: _kind, ...rest } = node("old", 3, { pendingQuestion: true });
    const olderServerNode = rest as TreeNode;
    expect(needsOwnerInput(olderServerNode)).toBe(true);
    expect(needsOwnerInput({ ...olderServerNode, pendingQuestion: false, status: "input" })).toBe(
      true,
    );
    expect(needsOwnerInput({ ...olderServerNode, pendingQuestion: false })).toBe(false);
    expect(isParentBoundInput(olderServerNode)).toBe(false);
    expect(isWaitingOnParent(olderServerNode)).toBe(false);
  });

  it("flags still raise attention on a parent-bound node", () => {
    const flagged = node("f", 2, {
      pendingRequestKind: "user_input",
      flags: [{ kind: "quiet" }],
    });
    expect(needsAttentionTreeNode(flagged)).toBe(true);
  });
});

describe("oldestAskerOf", () => {
  it("picks the asker with the oldest open question aimed at the target", () => {
    const tree = [
      node("target", 1, { questionsToAnswer: 2 }),
      node("late", 2, { openQuestion: asking("target", "2026-01-01T00:05:00.000Z") }),
      node("early", 2, { openQuestion: asking("target", "2026-01-01T00:01:00.000Z") }),
      node("other", 2, { openQuestion: asking("elsewhere", "2026-01-01T00:00:00.000Z") }),
    ];
    expect(oldestAskerOf(tree, "target")?.threadId).toBe("early");
    expect(oldestAskerOf(tree, "nobody")).toBeUndefined();
  });
});

describe("questionChipLabel", () => {
  it("pluralises", () => {
    expect(questionChipLabel(1)).toBe("1 question from children");
    expect(questionChipLabel(3)).toBe("3 questions from children");
  });
});
