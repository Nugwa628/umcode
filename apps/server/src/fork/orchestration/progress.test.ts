import { describe, expect, it } from "@effect/vitest";

import { computeNodeProgress } from "./progress.ts";
import type { TodoUnits, UnitCount } from "./treeCache.ts";
import type { TreeProgress } from "./wire.ts";

const own = (done: number, total: number): TreeProgress => ({
  done,
  total,
  ownDone: done,
  ownTotal: total,
  childrenDone: 0,
  childrenTotal: 0,
});

describe("computeNodeProgress", () => {
  it("reports each node's own progress independently without child rollup", () => {
    const actual = computeNodeProgress({
      threadIds: ["root", "lead", "leaf", "idle"],
      todoUnits: [
        { threadId: "root", done: 1, total: 2, hasDelegated: true },
        { threadId: "lead", done: 2, total: 3, hasDelegated: false },
      ],
      native: new Map<string, UnitCount | null>([
        ["leaf", { done: 4, total: 5 }],
        ["idle", null],
      ]),
    });

    expect(actual.get("root")).toEqual(own(1, 2));
    expect(actual.get("lead")).toEqual(own(2, 3));
    expect(actual.get("leaf")).toEqual(own(4, 5));
    expect(actual.has("idle")).toBe(false);
  });

  it("prefers t3_todos over native when t3_todos has progress", () => {
    const actual = computeNodeProgress({
      threadIds: ["worker"],
      todoUnits: [{ threadId: "worker", done: 1, total: 5, hasDelegated: false }],
      native: new Map<string, UnitCount | null>([["worker", { done: 4, total: 5 }]]),
    });

    expect(actual.get("worker")).toEqual(own(1, 5));
  });

  it("uses native progress when self t3_todos is untouched at 0/N and native has progress", () => {
    const actual = computeNodeProgress({
      threadIds: ["worker"],
      todoUnits: [{ threadId: "worker", done: 0, total: 5, hasDelegated: false }],
      native: new Map<string, UnitCount | null>([["worker", { done: 4, total: 5 }]]),
    });

    expect(actual.get("worker")).toEqual(own(4, 5));
  });

  it("keeps untouched 0/N t3_todos when native also has 0 progress or is null", () => {
    const actual = computeNodeProgress({
      threadIds: ["w-zero", "w-null"],
      todoUnits: [
        { threadId: "w-zero", done: 0, total: 5, hasDelegated: false },
        { threadId: "w-null", done: 0, total: 3, hasDelegated: false },
      ],
      native: new Map<string, UnitCount | null>([
        ["w-zero", { done: 0, total: 5 }],
        ["w-null", null],
      ]),
    });

    expect(actual.get("w-zero")).toEqual(own(0, 5));
    expect(actual.get("w-null")).toEqual(own(0, 3));
  });

  it("keeps 0/N delegated t3_todos authoritative over native progress", () => {
    const actual = computeNodeProgress({
      threadIds: ["lead"],
      todoUnits: [{ threadId: "lead", done: 0, total: 3, hasDelegated: true }],
      native: new Map<string, UnitCount | null>([["lead", { done: 2, total: 2 }]]),
    });

    expect(actual.get("lead")).toEqual(own(0, 3));
  });

  it("omits threads whose own total is 0", () => {
    const actual = computeNodeProgress({
      threadIds: ["zero-todo", "zero-native", "empty"],
      todoUnits: [{ threadId: "zero-todo", done: 0, total: 0 } satisfies TodoUnits],
      native: new Map<string, UnitCount | null>([
        ["zero-native", { done: 0, total: 0 }],
        ["empty", null],
      ]),
    });

    expect(actual.size).toBe(0);
  });
});
