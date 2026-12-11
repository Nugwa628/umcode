import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import type { ForkOrchStreamItem } from "@t3tools/contracts/fork/orchestrationStream";
import { AtomRegistry } from "effect/reactivity";
import { describe, expect, it } from "vite-plus/test";

import {
  burnAtom,
  opsAchatAtom,
  opsFlagsAtom,
  opsHoldsAtom,
  opsModeAtom,
  opsRolesAtom,
  opsSummaryAtom,
  opsTodosAtom,
  opsTreeAtom,
  planAtom,
  rootOpsAtom,
} from "./clientAtoms";
import { installFakeForkStream } from "./opsFakeStream";
import { opsStoreFor } from "./opsStore";

const ENV = EnvironmentId.make("env-atoms");
const ROOT = ThreadId.make("thread:root");
const VIEWER = ThreadId.make("thread:viewer");
const KEY = `${ENV}\u0000${VIEWER}`;
const nextTick = () => new Promise<void>((resolve) => queueMicrotask(resolve));

const node = (id: string, title = id) => ({
  threadId: ThreadId.make(id),
  taskId: null,
  parentThreadId: null,
  depth: 0,
  kind: "subagent" as const,
  title,
  link: id,
  status: "working" as const,
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 1, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: null,
  endedAt: null,
});

const MODE = {
  threadId: ROOT,
  enabled: true,
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: false,
  unassignedCanDelegate: false,
  requireReviewedPlan: false,
  quietAfterMs: 540_000,
  source: "owner" as const,
  revision: 1,
};
const SUMMARY = { active: 1, activeScripts: 0, holds: 0, listener: "off" as const };

let barriers = 0;

const settled = async (
  stream: ReturnType<typeof installFakeForkStream>,
  item: ForkOrchStreamItem,
) => {
  stream.emit(item);
  const barrier = ThreadId.make("thread:barrier");
  const store = opsStoreFor(ENV);
  barriers += 1;
  const target = barriers;
  await new Promise<void>((resolve) => {
    const off = store.subscribe(() => {
      if (store.getState().fronts.get(barrier) !== target) return;
      off();
      resolve();
    });
    stream.emit({ _tag: "fronts", threadId: barrier, revision: target });
  });
};

describe("ops atoms", () => {
  it("re-emit only for what changed", async () => {
    using stream = installFakeForkStream();
    const reg = AtomRegistry.make();
    const treeSeen: Array<unknown> = [];
    const unsubscribers = [
      reg.subscribe(opsTreeAtom(KEY), (value) => treeSeen.push(value)),
      reg.subscribe(opsModeAtom(KEY), () => undefined),
      reg.subscribe(opsRolesAtom(KEY), () => undefined),
      reg.subscribe(opsTodosAtom(KEY), () => undefined),
      reg.subscribe(opsHoldsAtom(KEY), () => undefined),
      reg.subscribe(opsFlagsAtom(KEY), () => undefined),
      reg.subscribe(opsAchatAtom(KEY), () => undefined),
    ];
    const summarySeen: Array<unknown> = [];
    const unsubscribeSummary = reg.subscribe(opsSummaryAtom(KEY), (value) =>
      summarySeen.push(value),
    );
    const unsubscribeRoot = reg.subscribe(rootOpsAtom(KEY), () => undefined);
    await nextTick();
    await nextTick();

    expect(stream.inputs[0]!.roots[0]).toMatchObject({ threadId: VIEWER });
    expect(stream.inputs[0]!.roots[0]!.interests).toEqual(
      expect.arrayContaining([
        "mode",
        "summary",
        "tree",
        "roles",
        "todos",
        "holds",
        "flags",
        "achat",
      ]),
    );
    expect(stream.inputs[0]!.roots[0]!.interests).not.toContain("burn");
    expect(reg.get(opsTreeAtom(KEY))).toBeUndefined();

    await settled(stream, { _tag: "bound", threadId: VIEWER, rootThreadId: ROOT });
    await settled(stream, {
      _tag: "snapshot",
      rootThreadId: ROOT,
      rev: 1,
      sections: {
        mode: MODE,
        summary: SUMMARY,
        tree: [node("a"), node("b")],
        todos: [],
        holds: { total: 0, running: [], waiting: [] },
        flags: [],
        achat: null,
      },
    });

    const tree = reg.get(opsTreeAtom(KEY))!;
    expect(tree).toHaveLength(2);
    expect(reg.get(rootOpsAtom(KEY))).toEqual({ _tag: "Ready", rootThreadId: ROOT });

    const emitted = treeSeen.length;
    const summaryEmitted = summarySeen.length;
    await settled(stream, { _tag: "delta", rootThreadId: ROOT, rev: 2 });
    expect(treeSeen).toHaveLength(emitted);

    await settled(stream, {
      _tag: "delta",
      rootThreadId: ROOT,
      rev: 3,
      tree: { upsert: [node("a", "renamed")], remove: [] },
    });
    expect(treeSeen.length).toBe(emitted + 1);
    expect(summarySeen).toHaveLength(summaryEmitted);
    expect(reg.get(opsTreeAtom(KEY))![1]).toBe(tree[1]);

    for (const unsubscribe of unsubscribers) unsubscribe();
    unsubscribeSummary();
    unsubscribeRoot();
    reg.dispose();
    await nextTick();
    await nextTick();
    expect(opsStoreFor(ENV).getState().connection).toBe("idle");
  });

  it("registers burn, plan and todos interest only while their own atom is read", async () => {
    using stream = installFakeForkStream();
    const reg = AtomRegistry.make();
    const offBurn = reg.subscribe(burnAtom(KEY), () => undefined);
    await nextTick();
    await nextTick();
    expect(stream.inputs.at(-1)!.roots[0]!.interests).toEqual(["burn"]);

    const offPlan = reg.subscribe(planAtom(KEY), () => undefined);
    const offTodos = reg.subscribe(opsTodosAtom(KEY), () => undefined);
    await nextTick();
    await nextTick();
    expect(stream.inputs.at(-1)!.roots[0]!.interests).toEqual(
      expect.arrayContaining(["burn", "plan", "todos"]),
    );
    offBurn();
    offPlan();
    offTodos();
    reg.dispose();
  });

  it("answers a stable NotFound for a thread that is not in an orchestration", async () => {
    using stream = installFakeForkStream();
    const reg = AtomRegistry.make();
    const offRoot = reg.subscribe(rootOpsAtom(KEY), () => undefined);
    const offPlan = reg.subscribe(planAtom(KEY), () => undefined);
    await nextTick();
    await settled(stream, { _tag: "bound", threadId: VIEWER, rootThreadId: null });
    const firstRoot = reg.get(rootOpsAtom(KEY));
    const firstPlan = reg.get(planAtom(KEY));
    expect(firstRoot).toEqual({ _tag: "NotFound" });
    expect(firstPlan).toEqual({ _tag: "NotFound" });

    // Another store commit must not allocate a fresh NotFound object.
    await settled(stream, { _tag: "bound", threadId: ROOT, rootThreadId: null });
    expect(reg.get(rootOpsAtom(KEY))).toBe(firstRoot);
    expect(reg.get(planAtom(KEY))).toBe(firstPlan);

    offRoot();
    offPlan();
    reg.dispose();
  });
});
