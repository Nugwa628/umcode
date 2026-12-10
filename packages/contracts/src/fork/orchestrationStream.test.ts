import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import { ThreadId } from "../baseSchemas.ts";
import type { HoldItem, ModeView, OpsTreeNode, RoleView, Summary, TodoItem } from "./opsWire.ts";
import {
  FORK_ORCH_WS_METHODS,
  ForkOrchRpcGroup,
  ForkOrchStreamItem,
  ForkOrchSubscribeInput,
} from "./orchestrationStream.ts";
import { emptyPlanView } from "./planWire.ts";

const root = ThreadId.make("thread:root");
const child = ThreadId.make("thread:child");

const summary: Summary = { active: 1, activeScripts: 0, holds: 1, listener: "off" };

const mode: ModeView = {
  threadId: root,
  enabled: true,
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: false,
  unassignedCanDelegate: false,
  requireReviewedPlan: false,
  quietAfterMs: 540_000,
  source: "owner",
  revision: 2,
};

const node: OpsTreeNode = {
  threadId: child,
  taskId: null,
  parentThreadId: root,
  depth: 1,
  kind: "subagent",
  title: "Child",
  link: "t3-thread://child",
  status: "working",
  providerInstanceId: "codex",
  model: "gpt",
  effort: null,
  tokens: { total: 120, unknown: false },
  role: { slug: "implementer", label: "Implementer", glyph: "hammer", tint: "blue" },
  failedOver: false,
  todo: null,
  flags: [{ kind: "quiet", sinceMs: 1_000 }],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: "2026-12-10T10:00:00.000Z",
  endedAt: null,
  progress: { done: 1, total: 2, ownDone: 1, ownTotal: 1, childrenDone: 0, childrenTotal: 1 },
};

const hold: HoldItem = {
  id: "todo:thread:child:a",
  section: "waiting",
  kind: "todo",
  title: "Ship it",
  detail: null,
  threadId: child,
  todoId: "a",
};

const todo: TodoItem = {
  threadId: child,
  id: "a",
  title: "Ship it",
  status: "pending",
  front: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: child,
  checklist: [{ id: "c1", text: "test", done: false }],
  journal: [],
  sortKey: 1,
  revision: 1,
  createdAt: "2026-12-10T10:00:00.000Z",
  updatedAt: "2026-12-10T10:00:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
};

const role: RoleView = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
};

const { gate, counts } = emptyPlanView();

const items: ReadonlyArray<ForkOrchStreamItem> = [
  { _tag: "bound", threadId: child, rootThreadId: root },
  { _tag: "bound", threadId: ThreadId.make("thread:loose"), rootThreadId: null },
  {
    _tag: "snapshot",
    rootThreadId: root,
    rev: 4,
    sections: {
      mode,
      summary,
      tree: [node],
      todos: [todo],
      undelivered: [],
      holds: { total: 1, running: [], waiting: [hold] },
      flags: [],
      achat: null,
      plan: emptyPlanView(),
      questions: [],
    },
  },
  {
    _tag: "delta",
    rootThreadId: root,
    rev: 5,
    summary,
    promotion: null,
    tree: {
      upsert: [node],
      remove: [ThreadId.make("thread:gone")],
      orderSplices: [{ at: 0, remove: 1, insert: [root, child] }],
    },
    holds: {
      total: 1,
      upsert: [hold],
      remove: ["script:1"],
      orderSplices: [{ at: 0, remove: 0, insert: [hold.id] }],
    },
    flags: {
      upsert: [
        {
          threadId: child,
          kind: "quiet",
          episode: "1000",
          detail: {},
          raisedAt: "2026-01-01T00:00:00.000Z",
        },
      ],
      remove: [{ threadId: root, kind: "silent_exit", episode: "e1" }],
    },
    todos: { upsert: [todo], remove: [{ threadId: root, id: "old" }] },
    plan: { rev: 0, plan: null, nodes: { upsert: [], remove: ["n1"] }, edges: [], gate, counts },
    achat: null,
  },
  { _tag: "delta", rootThreadId: root, rev: 6 },
  { _tag: "resync", rootThreadId: root },
  {
    _tag: "modesSnapshot",
    rev: 1,
    roots: [{ threadId: root, maxDepth: 3, maxActive: 24, revision: 2, summary }],
    members: [{ threadId: child, rootThreadId: root, roleSlug: "implementer" }],
    roles: [role],
    cooldowns: [],
    truncated: false,
  },
  {
    _tag: "modes",
    rev: 2,
    members: { upsert: [{ threadId: child, rootThreadId: root, roleSlug: null }], remove: [] },
    roots: { upsert: [], remove: [root] },
    summaries: [{ threadId: root, summary }],
    roles: [role],
  },
  { _tag: "fronts", threadId: child, revision: 3 },
];

const encodeItem = Schema.encodeSync(ForkOrchStreamItem);
const decodeItem = Schema.decodeUnknownSync(ForkOrchStreamItem);
const decodeItemExit = Schema.decodeUnknownExit(ForkOrchStreamItem);
const encodeInput = Schema.encodeSync(ForkOrchSubscribeInput);
const decodeInput = Schema.decodeUnknownSync(ForkOrchSubscribeInput);
const decodeInputExit = Schema.decodeUnknownExit(ForkOrchSubscribeInput);

describe("ForkOrchStreamItem", () => {
  it.each(items.map((item) => [item._tag, item] as const))("round-trips %s", (_tag, item) => {
    const wire = JSON.parse(JSON.stringify(encodeItem(item)));
    expect(decodeItem(wire)).toEqual(item);
  });

  it("rejects an unknown tag and a delta without its root", () => {
    expect(decodeItemExit({ _tag: "ops", rev: 1 })._tag).toBe("Failure");
    expect(decodeItemExit({ _tag: "delta", rev: 1 })._tag).toBe("Failure");
  });
});

describe("ForkOrchSubscribeInput", () => {
  it("round-trips and rejects an unknown section", () => {
    const input: ForkOrchSubscribeInput = {
      roots: [{ threadId: child, interests: ["tree", "todos", "plan"], afterRev: 5 }],
      modes: true,
      modesAfterRev: 2,
      frontsThreadIds: [child],
    };
    const wire = JSON.parse(JSON.stringify(encodeInput(input)));
    expect(decodeInput(wire)).toEqual(input);
    expect(
      decodeInputExit({ roots: [{ threadId: child, interests: ["everything"] }], modes: false })
        ._tag,
    ).toBe("Failure");
  });

  it("caps the roots and fronts lists at 64 entries", () => {
    const root = { threadId: child, interests: ["tree"] };
    expect(
      decodeInputExit({ roots: Array.from({ length: 64 }, () => root), modes: false })._tag,
    ).toBe("Success");
    expect(
      decodeInputExit({ roots: Array.from({ length: 65 }, () => root), modes: false })._tag,
    ).toBe("Failure");
    expect(
      decodeInputExit({
        roots: [],
        modes: false,
        frontsThreadIds: Array.from({ length: 65 }, () => child),
      })._tag,
    ).toBe("Failure");
  });

  it("registers one streaming method in its own group", () => {
    expect([...ForkOrchRpcGroup.requests.keys()]).toEqual([FORK_ORCH_WS_METHODS.subscribe]);
  });
});
