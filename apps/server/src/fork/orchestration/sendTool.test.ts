import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import { applyMode } from "./membership.ts";
import { resetForTests as resetMembershipCache } from "./membershipCache.ts";
import { member, Phase3World, scopeFor } from "./phase3.testkit.ts";
import { SendToolkit, sendHandlersLayer } from "./sendTool.ts";
import { OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";

const ROOT = "thread:st-root";
const LEAD = "thread:st-lead";
const LEAD2 = "thread:st-lead2";
const WORKER = "thread:st-worker";
const WORKER2 = "thread:st-worker2";
const LEAF = "thread:st-leaf";
const SCRIPT_OWN = "thread:st-script-own";
const SCRIPT_FOREIGN = "thread:st-script-foreign";
const SCRIPT_BELOW = "thread:st-script-below";
const OUTSIDE = "thread:st-outside";
const ROOT2 = "thread:st-root2";
const CHILD2 = "thread:st-child2";
const ROOT_OFF = "thread:st-root-off";
const CHILD_OFF = "thread:st-child-off";
const REVIEWER = "thread:st-reviewer";

interface Sent {
  readonly threadId: string;
  readonly message: string;
  readonly mode?: string;
  readonly freshContext?: boolean;
  readonly clientRequestId?: string;
}

const lineage = (parent: string, root: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(root),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  }) as never;

const scriptShell = (parent: string, runId: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(ROOT),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: null,
      workflowStep: true,
    },
    workflowRun: { runId },
  }) as never;

const world = () =>
  new Phase3World()
    .working(ROOT)
    .working(LEAD, lineage(ROOT, ROOT))
    .working(LEAD2, lineage(ROOT, ROOT))
    .working(WORKER, lineage(LEAD, ROOT))
    .working(WORKER2, lineage(LEAD2, ROOT))
    .working(LEAF, lineage(WORKER, ROOT))
    .working(SCRIPT_OWN, scriptShell(LEAD, "child-own"))
    .working(SCRIPT_FOREIGN, scriptShell(LEAD2, "child-foreign"))
    .working(SCRIPT_BELOW, scriptShell(LEAD2, "child-below"))
    .working(OUTSIDE)
    .working(ROOT2)
    .working(CHILD2, lineage(ROOT2, ROOT2))
    .working(ROOT_OFF)
    .working(CHILD_OFF, lineage(ROOT_OFF, ROOT_OFF))
    .idle(REVIEWER, lineage(ROOT, ROOT));

const scriptMember = (threadId: string, parent: string, runId: string, depth: number) =>
  member(threadId, parent, ROOT, {
    depth,
    kind: "script_worker",
    taskId: null,
    scriptRunId: `script-${runId}`,
    callName: "call",
    attempt: 0,
    childRunId: runId,
  });

const setup = Effect.gen(function* () {
  resetMembershipCache();
  const store = yield* OrchStore;
  const modes = new Map<string, number>();
  for (const root of [ROOT, ROOT2]) {
    const current = (yield* store.getMode(root))!;
    modes.set(root, current.revision);
    applyMode(
      yield* store.putMode(
        root,
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        current.revision,
      ),
    );
  }
  const off = (yield* store.getMode(ROOT_OFF))!;
  applyMode(yield* store.putMode(ROOT_OFF, { enabled: false, source: "owner" }, off.revision));
  yield* member(LEAD, ROOT, ROOT, { depth: 1 });
  yield* member(LEAD2, ROOT, ROOT, { depth: 1 });
  yield* member(WORKER, LEAD, ROOT, { depth: 2 });
  yield* member(WORKER2, LEAD2, ROOT, { depth: 2 });
  yield* member(LEAF, WORKER, ROOT, { depth: 3 });
  yield* scriptMember(SCRIPT_OWN, LEAD, "child-own", 2);
  yield* scriptMember(SCRIPT_FOREIGN, LEAD2, "child-foreign", 2);
  yield* scriptMember(SCRIPT_BELOW, LEAD2, "child-below", 2);
  yield* member(CHILD2, ROOT2, ROOT2, { depth: 1 });
  yield* member(CHILD_OFF, ROOT_OFF, ROOT_OFF, { depth: 1 });
  yield* member(REVIEWER, ROOT, ROOT, {
    depth: 1,
    roleSlug: "reviewer",
    roleSource: "orch_delegate",
  });
});

const provide = (fake: Phase3World, sent: Array<Sent>) =>
  Effect.provide(
    McpToolAccess.HandlersLayer.layer(sendHandlersLayer).pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          fake.layer,
          layerWithRoots([ROOT, ROOT2, ROOT_OFF]),
          Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
            sendToThread: (_scope, input) =>
              Effect.sync(() => {
                sent.push(input as Sent);
                return {
                  threadId: input.threadId,
                  messageId: "message-1",
                  runId: "run-1",
                  status: "running",
                  delivery: "queued",
                } as never;
              }),
          }),
        ),
      ),
    ),
  );

const send = (threadId: string, params: Record<string, unknown>) =>
  Effect.gen(function* () {
    const toolkit = yield* SendToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_send", { message: "hello", ...params } as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    const last = parts.at(-1)!;
    const result = last.result as Record<string, any>;
    return { isFailure: last.isFailure, result, message: String(result.message ?? "") };
  }).pipe(Effect.provide(scopeFor(threadId)));

const refused = (threadId: string, target: string) =>
  send(threadId, { threadId: target }).pipe(
    Effect.map((outcome) => {
      expect(outcome.isFailure, `${threadId} -> ${target}`).toBe(true);
      return outcome.message;
    }),
  );

const refusedWith = (target: string, params: Record<string, unknown>) =>
  send(ROOT, { threadId: target, ...params }).pipe(
    Effect.map((outcome) => {
      expect(outcome.isFailure).toBe(true);
      return outcome.message;
    }),
  );

it.effect("sends to a direct child and to a grandchild, passing the fields through", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    const direct = yield* send(ROOT, {
      threadId: LEAD,
      mode: "queue",
      freshContext: true,
      clientRequestId: "req-1",
    });
    expect(direct.isFailure).toBe(false);
    const deep = yield* send(ROOT, { threadId: WORKER });
    expect(deep.isFailure).toBe(false);
    const lead = yield* send(LEAD, { threadId: LEAF });
    expect(lead.isFailure).toBe(false);
    expect(sent).toEqual([
      {
        threadId: LEAD,
        message: "hello",
        mode: "queue",
        freshContext: true,
        clientRequestId: "req-1",
      },
      { threadId: WORKER, message: "hello" },
      { threadId: LEAF, message: "hello" },
    ]);
  }).pipe(provide(world(), sent));
});

it.effect("refuses self, a parent, a sibling's subtree, and a cousin", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    expect(yield* refused(LEAD, LEAD)).toContain("That is you");
    expect(yield* refused(WORKER, LEAD)).toContain("above you");
    expect(yield* refused(WORKER, ROOT)).toContain("t3_orch_ask_parent");
    expect(yield* refused(LEAD, LEAD2)).toContain("not below you");
    expect(yield* refused(LEAD, WORKER2)).toContain("only its parent messages it");
    expect(yield* refused(WORKER, WORKER2)).toContain("not below you");
    expect(sent).toEqual([]);
  }).pipe(provide(world(), sent));
});

it.effect("refuses threads outside the tree, pointing root at t3_thread_send", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    const rootMessage = yield* refused(ROOT, OUTSIDE);
    expect(rootMessage).toContain("outside your tree");
    expect(rootMessage).toContain("t3_thread_send");
    const leadMessage = yield* refused(LEAD, OUTSIDE);
    expect(leadMessage).toContain("outside your tree");
    expect(leadMessage).not.toContain("t3_thread_send");
    expect(yield* refused(ROOT, CHILD2)).toContain("outside your tree");
    expect(yield* refused(LEAD, CHILD2)).toContain("outside your tree");
    expect(yield* refused(ROOT, CHILD_OFF)).toContain("outside your tree");
    expect(sent).toEqual([]);
  }).pipe(provide(world(), sent));
});

it.effect("refuses a caller whose tree is off, and a caller that cannot delegate", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    expect(yield* refused(CHILD_OFF, ROOT_OFF)).toContain("Orchestration Mode");
    expect(yield* refused(ROOT_OFF, CHILD_OFF)).toContain("Orchestration Mode");
    expect(yield* refused(LEAF, LEAF)).toContain("do this work yourself");
    expect(yield* refused(LEAF, WORKER)).toContain("do this work yourself");
    expect(sent).toEqual([]);
  }).pipe(provide(world(), sent));
});

it.effect("points script workers at t3_workflow_script, or at the run's owner", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    const own = yield* refused(LEAD, SCRIPT_OWN);
    expect(own).toContain("your workflow run script-child-own");
    expect(own).toContain("t3_workflow_script action steer");
    expect(own).not.toContain("t3_workflow_stop");
    const foreign = yield* refused(LEAD, SCRIPT_FOREIGN);
    expect(foreign).toContain("workflow run owned by");
    expect(foreign).toContain("only that thread steers or stops it");
    expect(foreign).not.toContain("t3_orch_send");
    const below = yield* refused(ROOT, SCRIPT_BELOW);
    expect(below).toContain("workflow run owned by");
    expect(below).toContain("Message the owner with t3_orch_send.");
    expect(sent).toEqual([]);
  }).pipe(provide(world(), sent));
});

it.effect("reads the live mode: a stale cache that under-grants still sends", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    const store = yield* OrchStore;
    const live = (yield* store.getMode(ROOT))!;
    applyMode({ ...live, unassignedCanDelegate: false });
    const outcome = yield* send(LEAD, { threadId: WORKER });
    expect(outcome.isFailure).toBe(false);
    expect(sent.map((entry) => entry.threadId)).toEqual([WORKER]);
  }).pipe(provide(world(), sent));
});

it.effect("reads the live mode: a stale cache that over-grants is refused", () => {
  const sent: Array<Sent> = [];
  return Effect.gen(function* () {
    yield* setup;
    const store = yield* OrchStore;
    const live = (yield* store.getMode(ROOT))!;
    yield* store.putMode(
      ROOT,
      { enabled: true, unassignedCanDelegate: false, source: "owner" },
      live.revision,
    );
    applyMode({ ...live, unassignedCanDelegate: true });
    expect(yield* refused(LEAD, WORKER)).toContain("do this work yourself");
    expect(sent).toEqual([]);
  }).pipe(provide(world(), sent));
});

const reviewerRuns = (fake: Phase3World, uses: number) => {
  for (let ordinal = 1; ordinal <= uses; ordinal++) {
    fake.run(REVIEWER, { id: `run-${ordinal}`, ordinal, status: "completed" });
  }
  return fake;
};

it.effect("sends to a reviewer with fewer than three reviews, whether idle or queued", () => {
  const sent: Array<Sent> = [];
  const fake = reviewerRuns(world(), 2);
  return Effect.gen(function* () {
    yield* setup;
    for (const mode of [undefined, "auto", "queue"]) {
      const outcome = yield* send(ROOT, { threadId: REVIEWER, ...(mode ? { mode } : {}) });
      expect(outcome.isFailure, String(mode)).toBe(false);
    }
    expect(sent).toHaveLength(3);
  }).pipe(provide(fake, sent));
});

it.effect(
  "refuses a fourth review turn on a reviewer, telling the caller to delegate a fresh one",
  () => {
    const sent: Array<Sent> = [];
    const fake = reviewerRuns(world(), 3);
    return Effect.gen(function* () {
      yield* setup;
      for (const params of [{}, { mode: "auto" }, { mode: "queue" }]) {
        const message = yield* refusedWith(REVIEWER, params);
        expect(message).toContain("3-review reuse limit");
        expect(message).toContain("t3_orch_delegate");
      }
      expect(sent).toEqual([]);
    }).pipe(provide(fake, sent));
  },
);

it.effect("still steers a running third review", () => {
  const sent: Array<Sent> = [];
  const fake = reviewerRuns(world(), 3).working(REVIEWER, lineage(ROOT, ROOT));
  return Effect.gen(function* () {
    yield* setup;
    for (const mode of [undefined, "auto", "steer", "restart"]) {
      const outcome = yield* send(ROOT, { threadId: REVIEWER, ...(mode ? { mode } : {}) });
      expect(outcome.isFailure, String(mode)).toBe(false);
    }
    const queued = yield* send(ROOT, { threadId: REVIEWER, mode: "queue" });
    expect(queued.isFailure).toBe(true);
    for (const mode of [undefined, "steer"]) {
      const fresh = yield* send(ROOT, {
        threadId: REVIEWER,
        freshContext: true,
        ...(mode ? { mode } : {}),
      });
      expect(fresh.isFailure, `freshContext ${String(mode)}`).toBe(true);
      expect(fresh.message).toContain("3-review reuse limit");
    }
    expect(sent).toHaveLength(4);
  }).pipe(provide(fake, sent));
});

it.effect("does not limit sends to agents that are not reviewers", () => {
  const sent: Array<Sent> = [];
  const fake = reviewerRuns(world(), 3);
  fake.run(LEAD, { id: "lead-1", ordinal: 1, status: "completed" });
  fake.run(LEAD, { id: "lead-2", ordinal: 2, status: "completed" });
  fake.run(LEAD, { id: "lead-3", ordinal: 3, status: "completed" });
  return Effect.gen(function* () {
    yield* setup;
    const outcome = yield* send(ROOT, { threadId: LEAD, mode: "queue" });
    expect(outcome.isFailure).toBe(false);
  }).pipe(provide(fake, sent));
});
