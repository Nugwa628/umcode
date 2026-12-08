import { expect, it } from "@effect/vitest";

import type { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { AgentPolicyService } from "../../orchestration-v2/AgentPolicy.ts";
import {
  agentPolicyOf,
  canAskUserWith,
  canDelegateWith,
  completionBatchFor,
  delegationRefusal,
  effectiveCanDelegate,
  layer,
  liveDelegation,
  memberCanDelegate,
} from "./agentPolicy.ts";
import { evictTree, putMember, putRoot, resetForTests } from "./membershipCache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import type { OrchStore } from "./store.ts";
import { layerMemoryBare } from "./testkit.ts";

const mode = (
  over: { maxDepth?: number; unassignedCanDelegate?: boolean; scripts?: boolean } = {},
) => ({
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: over.maxDepth ?? 3,
  maxActive: 24,
  scriptsForLeads: over.scripts ?? true,
  unassignedCanDelegate: over.unassignedCanDelegate ?? false,
  quietAfterMs: 540_000,
});

const member = (
  depth: number,
  roleSlug: string | null,
  kind: "subagent" | "script_worker" = "subagent",
) => ({ rootThreadId: "root", depth, kind, parentThreadId: "root", roleSlug });

const seed = (over: Parameters<typeof mode>[0] = {}) => {
  resetForTests();
  resetRolesSnapshotForTests();
  putRoot("root", mode(over));
  putMember("lead", member(1, "lead"));
  putMember("implementer", member(1, "implementer"));
  putMember("spec-reviewer", member(1, "spec-reviewer"));
  putMember("lead-reviewer", member(1, "spec-reviewer"));
  putMember("plain", member(1, null));
  putMember("script", member(1, null, "script_worker"));
  putMember("edge-lead", member(3, "lead"));
  putMember("ghost", member(1, "deleted-custom-role"));
  putMember("fanout", member(1, "fanout-orchestrator"));
  putMember("mech", member(1, "mechanical-implementer"));
};

it("resolves the root, a lead and a worker to their policy kinds", () => {
  seed();
  expect(agentPolicyOf("root")).toMatchObject({
    kind: "root",
    depth: 0,
    maxDepth: 3,
    nativeSubagents: false,
    nativeTodos: false,
    canAskUser: true,
    key: "v2:root:0/3:s1:t0:u1",
  });
  expect(agentPolicyOf("lead")).toMatchObject({
    kind: "lead",
    depth: 1,
    nativeTodos: false,
    canAskUser: true,
    key: "v2:lead:1/3:s1:t0:u1",
  });
  expect(agentPolicyOf("implementer")).toMatchObject({
    kind: "worker",
    depth: 1,
    nativeTodos: true,
    nativeSubagents: false,
    canAskUser: false,
    key: "v2:worker:1/3:s1:t1:u0",
  });
});

it("gives only the owner of a worker part that part, and keys it apart", () => {
  seed();
  const fanout = agentPolicyOf("fanout")!;
  expect(fanout).toMatchObject({
    kind: "lead",
    workerPart: "mechanical-implementer",
    key: "v2:lead:1/3:s1:t0:u1:w:mechanical-implementer",
  });
  for (const threadId of ["root", "lead", "implementer", "mech", "plain", "ghost"]) {
    expect(agentPolicyOf(threadId)?.workerPart).toBeUndefined();
  }
  expect(agentPolicyOf("lead")!.key).not.toBe(fanout.key);
});

it("marks only a spec-reviewer worker as a plan reviewer and keys it apart", () => {
  seed();
  const reviewer = agentPolicyOf("spec-reviewer")!;
  const implementer = agentPolicyOf("implementer")!;
  expect(reviewer).toMatchObject({
    kind: "worker",
    planReviewer: true,
    key: "v2:worker:1/3:s1:t1:u0:r1",
  });
  expect(implementer.planReviewer).toBeFalsy();
  expect(agentPolicyOf("lead")?.planReviewer).toBeFalsy();
  expect(agentPolicyOf("root")?.planReviewer).toBeFalsy();
  expect(reviewer.key).not.toBe(implementer.key);
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("spec-reviewer")?.planReviewer).toBe(true);
});

it("makes a role-less member a worker unless the root lets it delegate", () => {
  seed();
  expect(agentPolicyOf("plain")?.kind).toBe("worker");
  expect(effectiveCanDelegate("plain")).toBe(false);
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("plain")?.kind).toBe("lead");
  expect(effectiveCanDelegate("plain")).toBe(true);
  expect(agentPolicyOf("implementer")?.kind).toBe("worker");
});

it("treats a deleted role like a role-less member", () => {
  seed();
  expect(agentPolicyOf("ghost")?.kind).toBe("worker");
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("ghost")?.kind).toBe("lead");
});

it("never lets a script worker or a member at the depth limit delegate", () => {
  seed({ unassignedCanDelegate: true });
  expect(agentPolicyOf("script")?.kind).toBe("worker");
  expect(agentPolicyOf("edge-lead")).toMatchObject({ kind: "worker", depth: 3 });
  expect(agentPolicyOf("edge-lead")?.canAskUser).toBe(false);
  expect(
    memberCanDelegate({ rootThreadId: "root", kind: "subagent", depth: 3, roleSlug: "lead" }),
  ).toBe(false);
  expect(memberCanDelegate({ rootThreadId: "root", kind: "root", depth: 0, roleSlug: null })).toBe(
    true,
  );
});

it("gives non-members no policy and no restriction", () => {
  seed();
  expect(agentPolicyOf("stranger")).toBeNull();
  expect(effectiveCanDelegate("stranger")).toBe(true);
  expect(
    memberCanDelegate({ rootThreadId: "gone", kind: "subagent", depth: 1, roleSlug: "lead" }),
  ).toBe(false);
});

it("changes the policy key when the role or the root's script setting changes", () => {
  seed();
  const lead = agentPolicyOf("lead")!;
  seed({ scripts: false });
  expect(agentPolicyOf("lead")!.key).not.toBe(lead.key);
  expect(agentPolicyOf("lead")!.scriptsForLeads).toBe(false);
  expect(agentPolicyOf("implementer")!.key).not.toBe(lead.key);
});

it("words the refusal by role, role-less and script worker", () => {
  seed();
  expect(
    delegationRefusal({
      rootThreadId: "root",
      kind: "subagent",
      depth: 1,
      roleSlug: "implementer",
    }),
  ).toBe("Your role (implementer) does not delegate; do this work yourself.");
  expect(
    delegationRefusal({ rootThreadId: "root", kind: "subagent", depth: 1, roleSlug: null }),
  ).toContain("no role");
  expect(
    delegationRefusal({ rootThreadId: "root", kind: "script_worker", depth: 1, roleSlug: null }),
  ).toContain("Workflow workers");
});

it.effect("serves the same policies through the service layer", () =>
  Effect.gen(function* () {
    seed();
    const service = yield* AgentPolicyService;
    expect(service.forThread("lead" as ThreadId)?.kind).toBe("lead");
    expect(service.forThread("stranger" as ThreadId)).toBeNull();
  }).pipe(Effect.provide(layer)),
);

const subject = (
  kind: "root" | "subagent" | "script_worker",
  depth: number,
  roleSlug: string | null = null,
) => ({ rootThreadId: "root", kind, depth, roleSlug });

const liveMode = { maxDepth: 3, unassignedCanDelegate: false };

it("grants nothing, not even to the root, when no enabled mode exists", () => {
  for (const s of [subject("root", 0), subject("subagent", 1, "lead"), subject("subagent", 1)]) {
    expect(canDelegateWith(s, undefined, { canDelegate: true })).toBe(false);
    expect(canAskUserWith(s, undefined, true)).toBe(false);
  }
});

it("applies the pure delegation and ask-user rules to the given mode and role", () => {
  const lead = { canDelegate: true };
  const worker = { canDelegate: false };
  expect(canDelegateWith(subject("root", 0), liveMode, undefined)).toBe(true);
  expect(canDelegateWith(subject("subagent", 1, "lead"), liveMode, lead)).toBe(true);
  expect(canDelegateWith(subject("subagent", 1, "implementer"), liveMode, worker)).toBe(false);
  expect(canDelegateWith(subject("subagent", 3, "lead"), liveMode, lead)).toBe(false);
  expect(canDelegateWith(subject("script_worker", 1), liveMode, lead)).toBe(false);
  expect(canDelegateWith(subject("subagent", 1), liveMode, undefined)).toBe(false);
  expect(
    canDelegateWith(
      subject("subagent", 1),
      { ...liveMode, unassignedCanDelegate: true },
      undefined,
    ),
  ).toBe(true);
  expect(canAskUserWith(subject("root", 0), liveMode, true)).toBe(true);
  expect(canAskUserWith(subject("subagent", 1, "lead"), liveMode, true)).toBe(true);
  expect(canAskUserWith(subject("subagent", 2, "lead"), liveMode, true)).toBe(false);
  expect(canAskUserWith(subject("subagent", 1, "implementer"), liveMode, false)).toBe(false);
});

it("keeps the cached root grant true on a cold mode cache", () => {
  resetForTests();
  expect(memberCanDelegate(subject("root", 0))).toBe(true);
  expect(memberCanDelegate(subject("subagent", 1, "lead"))).toBe(false);
});

const modeRow = (
  over: { enabled?: boolean; deletedAt?: string | null; maxDepth?: number } = {},
) => ({
  threadId: "root",
  enabled: over.enabled ?? true,
  maxDepth: over.maxDepth ?? 3,
  maxActive: 24,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
  quietAfterMs: 540_000,
  source: "owner" as const,
  revision: 1,
  enabledAt: "2026-01-01T00:00:00.000Z",
  disabledAt: null,
  deletedAt: over.deletedAt ?? null,
  updatedAt: "2026-01-01T00:00:00.000Z",
});

const fakeStore = (
  mode: ReturnType<typeof modeRow> | null,
  roles: ReadonlyArray<{ slug: string; canDelegate: boolean }>,
) =>
  ({
    getMode: () => Effect.succeed(mode),
    listRoles: () => Effect.succeed(roles),
  }) as unknown as OrchStore["Service"];

it.effect("reads the live mode and role rows instead of the caches", () =>
  Effect.gen(function* () {
    resetForTests();
    resetRolesSnapshotForTests();
    const store = fakeStore(modeRow(), [
      { slug: "lead", canDelegate: true },
      { slug: "implementer", canDelegate: false },
    ]);
    expect(yield* liveDelegation(store, subject("root", 0))).toMatchObject({
      canDelegate: true,
      canAskUser: true,
    });
    expect(yield* liveDelegation(store, subject("subagent", 1, "lead"))).toMatchObject({
      canDelegate: true,
      canAskUser: true,
    });
    expect(yield* liveDelegation(store, subject("subagent", 2, "lead"))).toMatchObject({
      canDelegate: true,
      canAskUser: false,
    });
    expect(yield* liveDelegation(store, subject("subagent", 1, "implementer"))).toMatchObject({
      canDelegate: false,
      canAskUser: false,
    });
    expect(yield* liveDelegation(store, subject("subagent", 1, "deleted-role"))).toMatchObject({
      canDelegate: false,
      canAskUser: false,
    });
  }),
);

it.effect("returns null for a missing, disabled or deleted mode row", () =>
  Effect.gen(function* () {
    const roles = [{ slug: "lead", canDelegate: true }];
    for (const row of [
      null,
      modeRow({ enabled: false }),
      modeRow({ deletedAt: "2026-02-01T00:00:00.000Z" }),
    ]) {
      expect(yield* liveDelegation(fakeStore(row, roles), subject("root", 0))).toBeNull();
      expect(
        yield* liveDelegation(fakeStore(row, roles), subject("subagent", 1, "lead")),
      ).toBeNull();
    }
  }),
);

it("never lets a spec-reviewer delegate, whatever its role settings say", () => {
  seed();
  const reviewer = {
    rootThreadId: "root",
    kind: "subagent" as const,
    depth: 1,
    roleSlug: "spec-reviewer",
  };
  expect(canDelegateWith(reviewer, mode(), { canDelegate: true })).toBe(false);
  expect(canDelegateWith(reviewer, mode({ unassignedCanDelegate: true }), undefined)).toBe(false);
  expect(canDelegateWith({ ...reviewer, roleSlug: "lead" }, mode(), { canDelegate: true })).toBe(
    true,
  );
});

it.effect("keeps an edited spec-reviewer a non-delegating worker in the live check", () =>
  Effect.gen(function* () {
    resetForTests();
    resetRolesSnapshotForTests();
    const store = fakeStore(modeRow(), [{ slug: "spec-reviewer", canDelegate: true }]);
    expect(yield* liveDelegation(store, subject("subagent", 1, "spec-reviewer"))).toMatchObject({
      canDelegate: false,
      canAskUser: false,
    });
  }),
);

it("resolves completionBatchFor for root, unknown threads, and preset roles", () => {
  seed();
  expect(completionBatchFor("root")).toBe(false);
  expect(completionBatchFor("stranger")).toBe(false);
  expect(completionBatchFor("fanout")).toBe(true);
  expect(completionBatchFor("mech")).toBe(false);
  expect(completionBatchFor("lead")).toBe(false);
  expect(completionBatchFor("implementer")).toBe(false);
  expect(completionBatchFor("plain")).toBe(false);
  expect(completionBatchFor("ghost")).toBe(false);
  evictTree("root");
  expect(completionBatchFor("fanout")).toBe(false);
});

it.effect("reflects live batchCompletions edits in completionBatchFor immediately", () =>
  Effect.gen(function* () {
    seed();
    putMember("custom-batch", member(1, "custom-batch"));
    expect(completionBatchFor("custom-batch")).toBe(false);
    const created = yield* saveRole("custom-batch", {
      label: "Custom Batch",
      chain: [],
      canDelegate: true,
      batchCompletions: true,
      expectedRevision: 0,
    });
    expect(completionBatchFor("custom-batch")).toBe(true);
    yield* saveRole("custom-batch", {
      chain: [],
      batchCompletions: false,
      expectedRevision: created.revision,
    });
    expect(completionBatchFor("custom-batch")).toBe(false);
    expect(completionBatchFor("lead")).toBe(false);
    const batched = yield* saveRole("lead", {
      chain: [],
      batchCompletions: true,
      expectedRevision: 1,
    });
    expect(completionBatchFor("lead")).toBe(true);
    yield* saveRole("lead", {
      chain: [],
      batchCompletions: false,
      expectedRevision: batched.revision,
    });
    expect(completionBatchFor("lead")).toBe(false);
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        resetForTests();
        resetRolesSnapshotForTests();
      }),
    ),
    Effect.provide(layerMemoryBare),
  ),
);

it("omits workerPart when a fan-out role is demoted to worker at maxDepth", () => {
  seed();
  putMember("deep-fanout", member(3, "fanout-orchestrator"));
  const policy = agentPolicyOf("deep-fanout");
  expect(policy?.kind).toBe("worker");
  expect(policy?.workerPart).toBeUndefined();
  expect(policy?.key).not.toContain("w:");
});
