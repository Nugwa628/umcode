import { NodeHttpServer } from "@effect/platform-node";
import { describe, expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as Bus from "./bus.ts";
import { putMember } from "./membershipCache.ts";
import { deliver } from "./outbox.ts";
import {
  addPlanDecision,
  addPlanFinding,
  addPlanNode,
  getPlanReady,
  initPlan,
  resetPlanRuntimeForTests,
  updatePlanNode,
} from "./plan.ts";
import { planRoutes, planRoutesLayer } from "./planHttp.ts";
import { decidePlanReview, requestPlanReview } from "./planReview.ts";
import { approvePlanForTest } from "./planV9.testkit.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const ROOT = "thread-root";
const KID = "thread-kid";
const PLAIN = "thread-plain";

type AuthMode =
  | { readonly kind: "ok"; readonly scopes: ReadonlyArray<string>; readonly sessionId?: string }
  | { readonly kind: "missing" }
  | { readonly kind: "guest" }
  | { readonly kind: "expired" }
  | { readonly kind: "mcp" };

const authLayer = (mode: AuthMode) =>
  Layer.mock(EnvironmentAuth.EnvironmentAuth)({
    authenticateHttpRequest: () => {
      switch (mode.kind) {
        case "ok":
          return Effect.succeed({
            scopes: mode.scopes,
            sessionId: mode.sessionId ?? "session:owner-1",
            proofKeyThumbprint: undefined,
          } as never);
        case "missing":
          return Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError());
        case "guest":
          return Effect.fail(
            new EnvironmentAuth.ServerAuthInvalidCredentialError({ diagnostic: "guest_share" }),
          );
        case "expired":
          return Effect.fail(
            new EnvironmentAuth.ServerAuthInvalidCredentialError({ diagnostic: "expired_session" }),
          );
        case "mcp":
          return Effect.fail(
            new EnvironmentAuth.ServerAuthInvalidCredentialError({
              diagnostic: "mcp_client_audience",
            }),
          );
      }
    },
  });

const json = (body: unknown) => HttpBody.text(JSON.stringify(body), "application/json");

const postJson = (client: HttpClient.HttpClient, url: string, body: unknown) =>
  client.post(url, { body: json(body) }).pipe(
    Effect.flatMap((response) =>
      Effect.map(response.json, (payload) => ({
        status: response.status,
        headers: response.headers,
        body: payload as any,
      })),
    ),
  );

const baseWorld = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.add(PLAIN);
  fake.child(ROOT, KID, "task-kid");
  return fake;
};

const idleThreadsLayer = (fake: FakeWorld) =>
  Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) => {
      const shell = fake.shellOf(id) as Record<string, unknown> | null;
      return Effect.succeed(
        (shell === null
          ? null
          : { ...shell, activeRunId: null, pendingBackgroundTasks: [] }) as never,
      );
    },
    sendToThread: (input) =>
      Effect.sync(() => {
        fake.sent.push({
          threadId: input.threadId,
          text: input.text,
          commandId: input.commandId,
        });
        return { delivery: "queued" } as never;
      }),
  });

const runWith = <A, E>(
  options: {
    readonly fake?: FakeWorld;
    readonly auth?: AuthMode;
    readonly deliverMode?: "fork" | "skip";
    readonly wrapStore?: (store: OrchStore["Service"]) => OrchStore["Service"];
  },
  body: (
    client: HttpClient.HttpClient,
  ) => Effect.Effect<
    A,
    E,
    OrchStore | ThreadManagementService.ThreadManagementService | Scope.Scope
  >,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      resetPlanRuntimeForTests();
      const fake = options.fake ?? baseWorld();
      const threads = idleThreadsLayer(fake);
      const auth = authLayer(
        options.auth ?? {
          kind: "ok",
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        },
      );
      const storeContext = yield* Layer.build(layerWithRoots([ROOT]));
      const rawStore = storeContext.mapUnsafe.get(OrchStore.key) as OrchStore["Service"];
      const serverStoreLayer =
        options.wrapStore === undefined
          ? Layer.succeedContext(storeContext)
          : Layer.succeed(OrchStore, options.wrapStore(rawStore));
      const routes =
        options.deliverMode === undefined
          ? planRoutesLayer
          : planRoutes({ deliverMode: options.deliverMode });
      yield* HttpRouter.serve(routes, {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(Layer.provide(Layer.mergeAll(threads, auth, serverStoreLayer)), Layer.build);
      return yield* body(yield* HttpClient.HttpClient).pipe(
        Effect.provideContext(storeContext),
        Effect.provide(threads),
      );
    }).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

const seedPlanWithDecision = Effect.gen(function* () {
  const view = yield* initPlan({
    rootThreadId: ROOT,
    callerId: ROOT,
    title: "Plan HTTP Test",
    nodes: [
      { nodeId: "prereq", title: "Prerequisite", kind: "review" },
      { nodeId: "after", title: "Downstream", kind: "review" },
    ],
  });
  const planId = view.plan!.planId;
  const finding = yield* addPlanFinding({
    rootThreadId: ROOT,
    callerId: ROOT,
    planId,
    source: "review",
    severity: "P1",
    summary: "Linked finding",
    nodeId: "prereq",
  });
  const dec = yield* addPlanDecision({
    rootThreadId: ROOT,
    callerId: ROOT,
    canGate: true,
    planId,
    nodeId: "dec-1",
    title: "Choose path",
    question: "Which option?",
    options: [
      { id: "opt-a", label: "Option A" },
      { id: "opt-b", label: "Option B" },
    ],
    dependsOn: ["prereq"],
    gates: ["after"],
    linkedFindingIds: [finding.finding.findingId],
  });
  return {
    planId,
    planRevision: dec.planRevision,
    decisionId: dec.decision.decisionId,
    decisionRevision: dec.decision.revision,
    findingId: finding.finding.findingId,
  };
});

const resolveUrl = (threadId: string, planId: string, decisionId: string) =>
  `/api/fork/orchestration/threads/${threadId}/plans/${planId}/decisions/${decisionId}/resolve`;

const resolveBatchUrl = (threadId: string, planId: string) =>
  `/api/fork/orchestration/threads/${threadId}/plans/${planId}/decisions/resolve-batch`;

const reopenUrl = (threadId: string, planId: string, decisionId: string) =>
  `/api/fork/orchestration/threads/${threadId}/plans/${planId}/decisions/${decisionId}/reopen`;

const archiveUrl = (threadId: string, planId: string) =>
  `/api/fork/orchestration/threads/${threadId}/plans/${planId}/archive`;

const reviewUrl = (threadId: string, planId: string) =>
  `/api/fork/orchestration/threads/${threadId}/plans/${planId}/review`;

describe("planHttp owner routes", () => {
  it.live("enforces auth matrix (401 x4 credential kinds and 403 read-only) on all 5 routes", () =>
    Effect.gen(function* () {
      const urls: ReadonlyArray<readonly [string, unknown]> = [
        [
          resolveUrl(ROOT, "plan_1", "D1"),
          {
            expectedRevision: 1,
            answer: { kind: "custom", text: "yes" },
            deferLinkedFindings: false,
          },
        ],
        [
          resolveBatchUrl(ROOT, "plan_1"),
          {
            items: [
              {
                decisionId: "D1",
                expectedRevision: 1,
                answer: { kind: "custom", text: "yes" },
              },
            ],
          },
        ],
        [reopenUrl(ROOT, "plan_1", "D1"), { expectedRevision: 1 }],
        [archiveUrl(ROOT, "plan_1"), { expectedRevision: 1 }],
        [
          reviewUrl(ROOT, "plan_1"),
          { action: "approve", expectedStructuralRevision: 1, expectedReviewGeneration: 0 },
        ],
      ];
      for (const kind of ["missing", "guest", "expired", "mcp"] as const) {
        yield* runWith({ auth: { kind } }, (client) =>
          Effect.gen(function* () {
            for (const [url, payload] of urls) {
              const res = yield* postJson(client, url, payload);
              expect(res.status, `${kind} ${url}`).toBe(401);
              expect(res.body.error, `${kind} ${url}`).toBe("unauthorized");
              expect(res.headers["cache-control"]).toBe("no-store");
            }
          }),
        );
      }
      yield* runWith({ auth: { kind: "ok", scopes: [AuthOrchestrationReadScope] } }, (client) =>
        Effect.gen(function* () {
          for (const [url, payload] of urls) {
            const res = yield* postJson(client, url, payload);
            expect(res.status, `read-only ${url}`).toBe(403);
            expect(res.body.error, `read-only ${url}`).toBe("insufficient_scope");
          }
        }),
      );
    }),
  );

  it.live(
    "enforces steps 3-7: bad path param (400), non-JSON (415), oversize (413), malformed/schema (400 before rootOf), missing/deleted root (404)",
    () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const seeded = yield* seedPlanWithDecision;

          const badThread = yield* postJson(
            client,
            resolveUrl("%20", seeded.planId, seeded.decisionId),
            {
              expectedRevision: 1,
              answer: { kind: "custom", text: "ok" },
              deferLinkedFindings: false,
            },
          );
          expect(badThread.status).toBe(400);
          expect(badThread.body.error).toBe("bad_request");

          const badParam = yield* postJson(client, resolveUrl(ROOT, "plan_%25ZZ", "D1"), {
            expectedRevision: 1,
            answer: { kind: "custom", text: "ok" },
            deferLinkedFindings: false,
          });
          expect(badParam.status).toBe(400);
          expect(badParam.body.error).toBe("bad_request");

          const wrongType = yield* client.post(resolveUrl(ROOT, seeded.planId, seeded.decisionId), {
            body: HttpBody.text("{}", "text/plain"),
          });
          expect(wrongType.status).toBe(415);
          expect(((yield* wrongType.json) as any).error).toBe("unsupported_media_type");

          const hugeText = "x".repeat(20_000);
          const tooLarge = yield* client.post(archiveUrl(ROOT, seeded.planId), {
            body: HttpBody.text(
              JSON.stringify({ expectedRevision: 1, pad: hugeText }),
              "application/json",
            ),
          });
          expect(tooLarge.status).toBe(413);
          expect(((yield* tooLarge.json) as any).error).toBe("too_large");

          const badJson = yield* client.post(archiveUrl(ROOT, seeded.planId), {
            body: HttpBody.text("{not-json", "application/json"),
          });
          expect(badJson.status).toBe(400);
          expect(((yield* badJson.json) as any).error).toBe("bad_request");

          const unknownKind = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: 1,
              answer: { kind: "magic", text: "yes" },
              deferLinkedFindings: false,
            },
          );
          expect(unknownKind.status).toBe(400);
          expect(unknownKind.body.error).toBe("bad_request");

          const emptyCustom = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: 1,
              answer: { kind: "custom", text: "" },
              deferLinkedFindings: false,
            },
          );
          expect(emptyCustom.status).toBe(400);
          expect(emptyCustom.body.error).toBe("bad_request");

          // Precedence: malformed body checked at step 6 before rootOf at step 7.
          const badBodyMissingRoot = yield* postJson(
            client,
            archiveUrl("thread-missing", seeded.planId),
            {
              expectedRevision: "not-an-int",
            },
          );
          expect(badBodyMissingRoot.status).toBe(400);
          expect(badBodyMissingRoot.body.error).toBe("bad_request");

          const missingRoot = yield* postJson(client, archiveUrl("thread-missing", seeded.planId), {
            expectedRevision: 1,
          });
          expect(missingRoot.status).toBe(404);
          expect(missingRoot.body.error).toBe("member_not_found");

          const nonMember = yield* postJson(client, archiveUrl(PLAIN, seeded.planId), {
            expectedRevision: 1,
          });
          expect(nonMember.status).toBe(404);
          expect(nonMember.body.error).toBe("member_not_found");

          const store = yield* OrchStore;
          const at = DateTime.formatIso(yield* DateTime.now);
          yield* store.transaction(store.deleteRoot(ROOT, at));
          const deletedRoot = yield* postJson(client, archiveUrl(ROOT, seeded.planId), {
            expectedRevision: seeded.planRevision,
          });
          expect(deletedRoot.status).toBe(404);
          expect(deletedRoot.body.error).toBe("member_not_found");
        }),
      ),
  );

  it.live(
    "returns 409 stale with currentPlanId: null when root deletion races inside the transaction",
    () => {
      let deleteOnce = false;
      return runWith(
        {
          wrapStore: (real) => ({
            ...real,
            withPlanLock: (rootThreadId, eff) =>
              real.withPlanLock(
                rootThreadId,
                Effect.gen(function* () {
                  if (deleteOnce) {
                    deleteOnce = false;
                    const at = DateTime.formatIso(yield* DateTime.now);
                    yield* real.deleteRoot(rootThreadId, at).pipe(Effect.orDie);
                  }
                  return yield* eff;
                }),
              ),
          }),
        },
        (client) =>
          Effect.gen(function* () {
            const seeded = yield* seedPlanWithDecision;
            deleteOnce = true;
            const res = yield* postJson(client, archiveUrl(ROOT, seeded.planId), {
              expectedRevision: seeded.planRevision,
            });
            expect(res.status).toBe(409);
            expect(res.body).toMatchObject({ error: "stale", currentPlanId: null });
          }),
      );
    },
  );

  it.live(
    "enforces steps 8-12 precedence: stale planId > not_found > stale revision > conflict > 422 semantic validation",
    () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const seeded = yield* seedPlanWithDecision;

          // Step 8 beats step 9: stale planId with unknown decisionId -> 409 stale with currentPlanId.
          const stalePlanUnknownDec = yield* postJson(client, resolveUrl(ROOT, "plan_old", "D99"), {
            expectedRevision: 1,
            answer: { kind: "custom", text: "ok" },
            deferLinkedFindings: false,
          });
          expect(stalePlanUnknownDec.status).toBe(409);
          expect(stalePlanUnknownDec.body).toMatchObject({
            error: "stale",
            currentPlanId: seeded.planId,
          });

          // Step 9: unknown decision in active plan -> 404 not_found.
          const unknownDec = yield* postJson(client, resolveUrl(ROOT, seeded.planId, "D99"), {
            expectedRevision: 1,
            answer: { kind: "custom", text: "ok" },
            deferLinkedFindings: false,
          });
          expect(unknownDec.status).toBe(404);
          expect(unknownDec.body.error).toBe("not_found");

          const unknownReopen = yield* postJson(client, reopenUrl(ROOT, seeded.planId, "D99"), {
            expectedRevision: 1,
          });
          expect(unknownReopen.status).toBe(404);
          expect(unknownReopen.body.error).toBe("not_found");

          // Step 10 beats step 11: stale revision while prerequisites incomplete -> 409 stale, not conflict.
          const staleBeforeConflict = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision + 99,
              answer: { kind: "option", optionId: "opt-a" },
              deferLinkedFindings: false,
            },
          );
          expect(staleBeforeConflict.status).toBe(409);
          expect(staleBeforeConflict.body).toMatchObject({
            error: "stale",
            currentRevision: seeded.decisionRevision,
          });

          // Step 11 on reopen: not resolved -> 409 conflict not_resolved.
          const notResolved = yield* postJson(
            client,
            reopenUrl(ROOT, seeded.planId, seeded.decisionId),
            { expectedRevision: seeded.decisionRevision },
          );
          expect(notResolved.status).toBe(409);
          expect(notResolved.body).toMatchObject({ error: "conflict", reason: "not_resolved" });

          // Complete prerequisite so resolving unlocks `after` for downstream reopen testing.
          const store = yield* OrchStore;
          yield* store.upsertMember({
            threadId: KID,
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            taskId: "task-kid",
            source: "delegate",
          });
          yield* store.plans.updateFinding(seeded.planId, seeded.findingId, {
            status: "verified_closed",
            note: "closed for prereq",
            closedBy: ROOT,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId: seeded.planId,
            nodeId: "prereq",
            status: "running",
            threadId: KID,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId: seeded.planId,
            nodeId: "prereq",
            status: "done",
          });

          // Step 12: unknown optionId -> 422 bad_request.
          const unknownOpt = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "option", optionId: "opt-unknown" },
              deferLinkedFindings: false,
            },
          );
          expect(unknownOpt.status).toBe(422);
          expect(unknownOpt.body.error).toBe("bad_request");

          // Step 12: blank custom text after trim -> 422 bad_request.
          const blankCustom = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "custom", text: "   \t\n" },
              deferLinkedFindings: false,
            },
          );
          expect(blankCustom.status).toBe(422);
          expect(blankCustom.body.error).toBe("bad_request");

          // Step 12: note on custom answer -> 422 bad_request.
          const customWithNote = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "custom", text: "Proceed", note: "Not allowed" },
              deferLinkedFindings: false,
            },
          );
          expect(customWithNote.status).toBe(422);
          expect(customWithNote.body.error).toBe("bad_request");

          // Step 13: resolve succeeds (200).
          const resolved = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "option", optionId: "opt-a", note: "Ship it" },
              deferLinkedFindings: false,
            },
          );
          expect(resolved.status).toBe(200);
          expect(resolved.body.outboxRows).toBeUndefined();
          expect(resolved.body).toMatchObject({
            version: 1,
            decision: {
              decisionId: seeded.decisionId,
              status: "resolved",
              optionId: "opt-a",
              resolvedBy: "session:owner-1",
            },
            newlyReady: ["after"],
            notified: [ROOT],
          });

          // Step 10 beats step 11: stale revision on already-resolved decision -> 409 stale, not conflict.
          const staleResolved = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "option", optionId: "opt-b" },
              deferLinkedFindings: false,
            },
          );
          expect(staleResolved.status).toBe(409);
          expect(staleResolved.body).toMatchObject({
            error: "stale",
            currentRevision: resolved.body.decision.revision,
          });

          // Step 11: current revision on already-resolved decision -> 409 conflict already_resolved.
          const alreadyResolved = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.decisionId),
            {
              expectedRevision: resolved.body.decision.revision,
              answer: { kind: "option", optionId: "opt-b" },
              deferLinkedFindings: false,
            },
          );
          expect(alreadyResolved.status).toBe(409);
          expect(alreadyResolved.body).toMatchObject({
            error: "conflict",
            reason: "already_resolved",
          });

          // Step 11 on reopen: downstream progressed -> 409 conflict with affected list.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId: seeded.planId,
            nodeId: "after",
            status: "running",
            threadId: KID,
          });
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId: seeded.planId,
            nodeId: "after",
            status: "done",
          });
          const downstreamBlocked = yield* postJson(
            client,
            reopenUrl(ROOT, seeded.planId, seeded.decisionId),
            { expectedRevision: resolved.body.decision.revision },
          );
          expect(downstreamBlocked.status).toBe(409);
          expect(downstreamBlocked.body).toMatchObject({
            error: "conflict",
            reason: "downstream_progressed",
            affected: ["after"],
          });
        }),
      ),
  );

  it.live(
    "resolves with linked finding deferral, reopens, and archives with running-node conflict check",
    () => {
      const fake = baseWorld();
      return runWith({ fake }, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.upsertMember({
            threadId: KID,
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            taskId: "task-kid",
            source: "delegate",
          });
          putMember(KID, {
            rootThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            roleSlug: null,
            parentThreadId: ROOT,
          });

          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Lifecycle Plan",
            nodes: [
              { nodeId: "work", title: "Work", kind: "review" },
              { nodeId: "after", title: "After", kind: "review" },
            ],
          });
          const planId = view.plan!.planId;
          const f1 = yield* addPlanFinding({
            rootThreadId: ROOT,
            callerId: KID,
            planId,
            source: "review",
            severity: "P1",
            summary: "Needs owner call",
            nodeId: "work",
          });
          const dec = yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: KID,
            canGate: true,
            planId,
            nodeId: "dec-life",
            title: "Defer or fix",
            question: "Defer finding?",
            options: [{ id: "defer", label: "Defer" }],
            linkedFindingIds: [f1.finding.findingId],
            gates: ["after"],
          });

          const events = yield* Bus.subscribe;
          const planPublishes: Array<Bus.BusEvent> = [];
          const gotOps = yield* Deferred.make<void>();
          const collector = yield* Stream.runForEach(events, (event) =>
            Effect.gen(function* () {
              if (event.type === "ops" && event.rootThreadId === ROOT) {
                planPublishes.push(event);
                if (event.sections.includes("plan")) yield* Deferred.succeed(gotOps, undefined);
              }
            }),
          ).pipe(Effect.forkChild({ startImmediately: true }));

          // Resolve via member threadId (routes to root plan) and defer linked finding.
          const resolved = yield* postJson(
            client,
            resolveUrl(KID, planId, dec.decision.decisionId),
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "option", optionId: "defer", note: "Next release" },
              deferLinkedFindings: true,
            },
          );
          expect(resolved.status).toBe(200);
          expect(resolved.body).toMatchObject({
            version: 1,
            decision: {
              decisionId: dec.decision.decisionId,
              status: "resolved",
              deferredFindingIds: [f1.finding.findingId],
            },
            newlyReady: ["after"],
            notified: [ROOT, KID],
          });
          yield* Deferred.await(gotOps);
          yield* Fiber.interrupt(collector);
          expect(planPublishes.some((e) => e.type === "ops" && e.sections.includes("plan"))).toBe(
            true,
          );

          // Reopen reverses deferral and restores pending decision.
          const reopened = yield* postJson(
            client,
            reopenUrl(ROOT, planId, dec.decision.decisionId),
            {
              expectedRevision: resolved.body.decision.revision,
            },
          );
          expect(reopened.status).toBe(200);
          expect(reopened.body).toMatchObject({
            version: 1,
            decision: { decisionId: dec.decision.decisionId, status: "pending" },
            reopenedFindings: [f1.finding.findingId],
          });

          // Mark work running -> archive returns 409 stale on wrong rev, 409 conflict on current rev.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "work",
            status: "running",
            threadId: KID,
          });
          const snapRunning = (yield* store.plans.getActive(ROOT))!;
          const staleArchive = yield* postJson(client, archiveUrl(ROOT, planId), {
            expectedRevision: snapRunning.revision - 1,
          });
          expect(staleArchive.status).toBe(409);
          expect(staleArchive.body).toMatchObject({
            error: "stale",
            currentRevision: snapRunning.revision,
          });

          const runningConflict = yield* postJson(client, archiveUrl(ROOT, planId), {
            expectedRevision: snapRunning.revision,
          });
          expect(runningConflict.status).toBe(409);
          expect(runningConflict.body).toMatchObject({
            error: "conflict",
            reason: "running",
            affected: ["work"],
          });

          // Stop work node -> owner archive succeeds even with pending decision + open finding.
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "work",
            status: "failed",
            notes: "stopped for archive",
          });
          const snapIdle = (yield* store.plans.getActive(ROOT))!;
          const archived = yield* postJson(client, archiveUrl(ROOT, planId), {
            expectedRevision: snapIdle.revision,
          });
          expect(archived.status).toBe(200);
          expect(archived.body).toMatchObject({
            version: 1,
            planId,
            archivedAt: expect.any(String),
          });

          // Archived plan is no longer active -> subsequent call returns 409 stale { currentPlanId: null }.
          const afterArchive = yield* postJson(client, archiveUrl(ROOT, planId), {
            expectedRevision: snapIdle.revision,
          });
          expect(afterArchive.status).toBe(409);
          expect(afterArchive.body).toMatchObject({ error: "stale", currentPlanId: null });
        }),
      );
    },
  );

  it.live(
    "answers 409 and keeps the decision resolved when reopen would exceed the findings cap",
    () => {
      const fake = baseWorld();
      return runWith({ fake }, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Findings Cap Plan",
            nodes: [{ nodeId: "work", title: "Work", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const deferred = yield* addPlanFinding({
            rootThreadId: ROOT,
            callerId: ROOT,
            planId,
            source: "review",
            severity: "P2",
            summary: "Deferred by decision",
          });
          const dec = yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            nodeId: "dec-cap",
            title: "Defer?",
            question: "Defer finding?",
            options: [{ id: "defer", label: "Defer" }],
            linkedFindingIds: [deferred.finding.findingId],
            gates: ["work"],
          });
          const resolved = yield* postJson(
            client,
            resolveUrl(ROOT, planId, dec.decision.decisionId),
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "option", optionId: "defer" },
              deferLinkedFindings: true,
            },
          );
          expect(resolved.status).toBe(200);
          for (let i = 0; i < 120; i += 1) {
            yield* store.plans.addFinding(planId, {
              source: "review",
              severity: "info",
              summary: `filler ${i}`,
              nodeId: null,
              createdBy: ROOT,
            });
          }

          const reopened = yield* postJson(
            client,
            reopenUrl(ROOT, planId, dec.decision.decisionId),
            {
              expectedRevision: resolved.body.decision.revision,
            },
          );
          expect(reopened.status).toBe(409);
          expect(reopened.body).toMatchObject({ error: "conflict" });
          expect(reopened.body.message).toContain("120");

          expect((yield* store.plans.getDecision(planId, dec.decision.decisionId))?.status).toBe(
            "resolved",
          );
          const snap = (yield* store.plans.getSnapshot(planId))!;
          expect(
            snap.findings.filter((f) => f.status === "open" || f.status === "assigned"),
          ).toHaveLength(120);
          expect((yield* store.plans.getFinding(planId, deferred.finding.findingId))?.status).toBe(
            "owner_deferred",
          );
        }),
      );
    },
  );

  describe("review route", () => {
    const seedReviewPlan = Effect.gen(function* () {
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Review HTTP Test",
        nodes: [{ nodeId: "a", title: "A", kind: "build" }],
      });
      return view.plan!.planId;
    });

    const currentReview = Effect.gen(function* () {
      const store = yield* OrchStore;
      const plan = (yield* store.plans.getActive(ROOT))!;
      return {
        structuralRevision: plan.structuralRevision,
        reviewGeneration: plan.reviewGeneration,
        reviewState: plan.reviewState,
      };
    });

    const seedReviewer = Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: KID,
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        taskId: "task-kid",
        source: "follower",
        roleSlug: "spec-reviewer",
        roleSource: "orch_delegate",
      });
    });

    it.live("owner approves and revokes, pinned to the structural revision and generation", () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const planId = yield* seedReviewPlan;
          const before = yield* currentReview;
          const approved = yield* postJson(client, reviewUrl(ROOT, planId), {
            action: "approve",
            expectedStructuralRevision: before.structuralRevision,
            expectedReviewGeneration: before.reviewGeneration,
          });
          expect(approved.status).toBe(200);
          expect(approved.body).toMatchObject({
            version: 1,
            planId,
            review: { state: "owner_approved", reason: null },
          });
          const after = yield* currentReview;
          const revoked = yield* postJson(client, reviewUrl(ROOT, planId), {
            action: "revoke",
            expectedStructuralRevision: after.structuralRevision,
            expectedReviewGeneration: after.reviewGeneration,
          });
          expect(revoked.status).toBe(200);
          expect(revoked.body.review).toMatchObject({ state: "unreviewed", reason: "revoked" });
        }),
      ),
    );

    it.live("owner approve clears node review flags and revoke flags active work nodes", () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Review flags",
            nodes: [
              { nodeId: "a", title: "A", kind: "build" },
              { nodeId: "d", title: "D", kind: "build", status: "done" },
              { nodeId: "r", title: "R", kind: "review" },
            ],
          });
          const planId = view.plan!.planId;
          const pendingIds = (nodes: ReadonlyArray<{ nodeId: string; reviewPending?: boolean }>) =>
            nodes.filter((node) => node.reviewPending === true).map((node) => node.nodeId);
          expect(pendingIds(view.nodes)).toEqual(["a"]);
          expect(view.counts.pendingReview).toBe(1);

          const before = yield* currentReview;
          const approved = yield* postJson(client, reviewUrl(ROOT, planId), {
            action: "approve",
            expectedStructuralRevision: before.structuralRevision,
            expectedReviewGeneration: before.reviewGeneration,
          });
          expect(approved.status).toBe(200);
          const approvedView = yield* store.plans.getPlanView(ROOT);
          expect(pendingIds(approvedView.nodes)).toEqual([]);
          expect(approvedView.counts.pendingReview).toBe(0);

          const after = yield* currentReview;
          const revoked = yield* postJson(client, reviewUrl(ROOT, planId), {
            action: "revoke",
            expectedStructuralRevision: after.structuralRevision,
            expectedReviewGeneration: after.reviewGeneration,
          });
          expect(revoked.status).toBe(200);
          const revokedView = yield* store.plans.getPlanView(ROOT);
          expect(pendingIds(revokedView.nodes)).toEqual(["a"]);
          expect(revokedView.counts.pendingReview).toBe(1);
        }),
      ),
    );

    it.live(
      "owner revokes surviving lane approvals after an added lane makes the plan unreviewed",
      () =>
        runWith({}, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Delta revoke",
              nodes: [
                { nodeId: "a", title: "A", kind: "lane" },
                { nodeId: "b", title: "B", kind: "lane" },
              ],
            });
            const planId = view.plan!.planId;
            const owner = (action: "approve" | "revoke") =>
              Effect.gen(function* () {
                const current = yield* currentReview;
                return yield* postJson(client, reviewUrl(ROOT, planId), {
                  action,
                  expectedStructuralRevision: current.structuralRevision,
                  expectedReviewGeneration: current.reviewGeneration,
                });
              });
            expect((yield* owner("approve")).status).toBe(200);
            yield* addPlanNode({
              rootThreadId: ROOT,
              planId,
              node: { nodeId: "c", title: "C", kind: "lane" },
            });
            expect((yield* currentReview).reviewState).toBe("unreviewed");
            expect((yield* store.plans.getPlanView(ROOT)).counts.pendingReview).toBe(1);

            const revoked = yield* owner("revoke");
            expect(revoked.status).toBe(200);
            expect(revoked.body.review).toMatchObject({ state: "unreviewed", reason: "revoked" });
            expect((yield* store.plans.getPlanView(ROOT)).counts.pendingReview).toBe(3);

            const again = yield* owner("revoke");
            expect(again.status).toBe(409);
            expect(again.body).toMatchObject({ error: "stale" });
          }),
        ),
    );

    it.live(
      "answers 409 stale with the structural revision for a wrong pin or a revoke while unreviewed",
      () =>
        runWith({}, (client) =>
          Effect.gen(function* () {
            const planId = yield* seedReviewPlan;
            const before = yield* currentReview;
            const wrongRevision = yield* postJson(client, reviewUrl(ROOT, planId), {
              action: "approve",
              expectedStructuralRevision: before.structuralRevision + 1,
              expectedReviewGeneration: before.reviewGeneration,
            });
            expect(wrongRevision.status).toBe(409);
            expect(wrongRevision.body).toMatchObject({
              error: "stale",
              currentRevision: before.structuralRevision,
            });
            const wrongGeneration = yield* postJson(client, reviewUrl(ROOT, planId), {
              action: "approve",
              expectedStructuralRevision: before.structuralRevision,
              expectedReviewGeneration: before.reviewGeneration + 1,
            });
            expect(wrongGeneration.status).toBe(409);
            expect(wrongGeneration.body).toMatchObject({
              error: "stale",
              currentRevision: before.structuralRevision,
            });
            const revokeUnreviewed = yield* postJson(client, reviewUrl(ROOT, planId), {
              action: "revoke",
              expectedStructuralRevision: before.structuralRevision,
              expectedReviewGeneration: before.reviewGeneration,
            });
            expect(revokeUnreviewed.status).toBe(409);
            expect(revokeUnreviewed.body).toMatchObject({ error: "stale" });
            expect((yield* currentReview).reviewState).toBe("unreviewed");
          }),
        ),
    );

    it.live("lets exactly one of two concurrent approves at the same generation win", () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const planId = yield* seedReviewPlan;
          const before = yield* currentReview;
          const body = {
            action: "approve",
            expectedStructuralRevision: before.structuralRevision,
            expectedReviewGeneration: before.reviewGeneration,
          };
          const results = yield* Effect.all(
            [
              postJson(client, reviewUrl(ROOT, planId), body),
              postJson(client, reviewUrl(ROOT, planId), body),
            ],
            { concurrency: 2 },
          );
          expect(results.map((res) => res.status).toSorted()).toEqual([200, 409]);
          expect(results.find((res) => res.status === 409)!.body.error).toBe("stale");
        }),
      ),
    );

    it.live("owner approval during review leaves the reviewer unable to decide", () =>
      runWith({}, (client) =>
        Effect.gen(function* () {
          const planId = yield* seedReviewPlan;
          yield* seedReviewer;
          yield* requestPlanReview({ rootThreadId: ROOT, planId, reviewerThreadId: KID });
          const reviewing = yield* currentReview;
          expect(reviewing.reviewState).toBe("in_review");
          const approved = yield* postJson(client, reviewUrl(ROOT, planId), {
            action: "approve",
            expectedStructuralRevision: reviewing.structuralRevision,
            expectedReviewGeneration: reviewing.reviewGeneration,
          });
          expect(approved.status).toBe(200);
          const decided = yield* Effect.flip(
            decidePlanReview({
              rootThreadId: ROOT,
              callerId: KID,
              planId,
              reviewRevision: reviewing.structuralRevision,
              reviewGeneration: reviewing.reviewGeneration,
              verdict: "approve",
            }),
          );
          expect(decided.message).toContain("is not in review");
        }),
      ),
    );
  });

  it.live(
    "resolves a pending decision while its prerequisite is running, emits outbox notification, and withholds downstream nodes from newlyReady until prerequisite completes",
    () => {
      const fake = baseWorld();
      return runWith({ fake }, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.upsertMember({
            threadId: KID,
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            taskId: "task-kid",
            source: "delegate",
          });
          putMember(KID, {
            rootThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            roleSlug: null,
            parentThreadId: ROOT,
          });
          const view = yield* initPlan({
            rootThreadId: ROOT,
            callerId: ROOT,
            title: "Early Resolve Plan",
            nodes: [
              { nodeId: "sl-perf", title: "Perf", kind: "review" },
              { nodeId: "release", title: "Release", kind: "review" },
            ],
          });
          const planId = view.plan!.planId;
          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "sl-perf",
            status: "running",
            threadId: KID,
          });
          const dec = yield* addPlanDecision({
            rootThreadId: ROOT,
            callerId: ROOT,
            canGate: true,
            planId,
            question: "Tag v0.1.3?",
            options: [
              { id: "yes", label: "Tag v0.1.3" },
              { id: "no", label: "Hold" },
            ],
            dependsOn: ["sl-perf"],
            gates: ["release"],
          });

          const resolved = yield* postJson(
            client,
            resolveUrl(ROOT, planId, dec.decision.decisionId),
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "option", optionId: "yes" },
              deferLinkedFindings: false,
            },
          );
          expect(resolved.status).toBe(200);
          expect(resolved.body).toMatchObject({
            version: 1,
            decision: {
              decisionId: dec.decision.decisionId,
              status: "resolved",
              optionId: "yes",
            },
            newlyReady: [],
            notified: [ROOT],
          });

          const commandId = `command:umcode-orch:plan-decision:${encodeURIComponent(planId)}:${encodeURIComponent(dec.decision.decisionId)}:${resolved.body.decision.revision}:root`;
          const outboxRow = yield* store.getOutbox(commandId);
          expect(outboxRow).not.toBeNull();
          expect(outboxRow!.text).toContain("Tag v0.1.3 (yes)");
          expect(outboxRow!.text).not.toContain("Newly ready nodes:");

          const readyWhileRunning = yield* getPlanReady(ROOT, planId);
          expect(readyWhileRunning.ready.map((n) => n.nodeId)).toEqual([]);

          yield* updatePlanNode({
            rootThreadId: ROOT,
            planId,
            nodeId: "sl-perf",
            status: "done",
          });
          const readyAfterDone = yield* getPlanReady(ROOT, planId);
          expect(readyAfterDone.ready.map((n) => n.nodeId)).toEqual(["release"]);
        }),
      );
    },
  );

  describe("resolve-batch route", () => {
    it.live(
      "resolves multiple pending decisions atomically with one Root outbox message and one combined wakeup per distinct non-root creator",
      () => {
        const fake = baseWorld();
        const LEAD_A = "thread-lead-a";
        const LEAD_B = "thread-lead-b";
        fake.child(ROOT, LEAD_A, "task-lead-a");
        fake.child(ROOT, LEAD_B, "task-lead-b");
        return runWith({ fake, deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            for (const [id, taskId] of [
              [LEAD_A, "task-lead-a"],
              [LEAD_B, "task-lead-b"],
            ] as const) {
              yield* store.upsertMember({
                threadId: id,
                rootThreadId: ROOT,
                parentThreadId: ROOT,
                depth: 1,
                kind: "subagent",
                taskId,
                source: "delegate",
              });
              putMember(id, {
                rootThreadId: ROOT,
                depth: 1,
                kind: "subagent",
                roleSlug: null,
                parentThreadId: ROOT,
              });
            }

            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Batch Resolve Plan",
              nodes: [
                { nodeId: "work", title: "Work", kind: "review" },
                { nodeId: "after-ab", title: "After A and B", kind: "review" },
                { nodeId: "after-root", title: "After Root", kind: "review" },
              ],
            });
            const planId = view.plan!.planId;
            const f1 = yield* addPlanFinding({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              planId,
              source: "review",
              severity: "P1",
              summary: "Finding to defer",
              nodeId: "work",
            });
            const d1 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              canGate: true,
              planId,
              nodeId: "dec-1",
              title: "Lead A decision 1",
              question: "Lead A Q1?",
              options: [
                { id: "opt-1", label: "Choice One" },
                { id: "opt-2", label: "Choice Two" },
              ],
              linkedFindingIds: [f1.finding.findingId],
              gates: ["after-ab"],
            });
            const d2 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              canGate: true,
              planId,
              nodeId: "dec-2",
              title: "Lead A decision 2",
              question: "Lead A Q2?",
              options: [{ id: "ship", label: "Ship" }],
              gates: ["after-ab"],
            });
            const d3 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_B,
              canGate: true,
              planId,
              nodeId: "dec-3",
              title: "Lead B decision",
              question: "Lead B Q3?",
              gates: ["after-ab"],
            });
            const d4 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: true,
              planId,
              nodeId: "dec-4",
              title: "Root decision",
              question: "Root Q4?",
              gates: ["after-root"],
            });

            const events = yield* Bus.subscribe;
            const gotOps = yield* Deferred.make<void>();
            const collector = yield* Stream.runForEach(events, (event) =>
              event.type === "ops" && event.rootThreadId === ROOT && event.sections.includes("plan")
                ? Deferred.succeed(gotOps, undefined).pipe(Effect.asVoid)
                : Effect.void,
            ).pipe(Effect.forkChild({ startImmediately: true }));

            const res = yield* postJson(client, resolveBatchUrl(LEAD_A, planId), {
              items: [
                {
                  decisionId: d1.decision.decisionId,
                  expectedRevision: d1.decision.revision,
                  answer: { kind: "option", optionId: "opt-1", note: "Keep it simple" },
                  deferLinkedFindings: true,
                },
                {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "option", optionId: "ship" },
                },
                {
                  decisionId: d3.decision.decisionId,
                  expectedRevision: d3.decision.revision,
                  answer: { kind: "custom", text: "Use Postgres" },
                },
                {
                  decisionId: d4.decision.decisionId,
                  expectedRevision: d4.decision.revision,
                  answer: { kind: "custom", text: "Enable flag" },
                },
              ],
            });
            expect(res.status).toBe(200);
            expect(res.headers["cache-control"]).toBe("no-store");
            expect(res.body).toMatchObject({
              version: 1,
              resolvedDecisionIds: [
                d1.decision.decisionId,
                d2.decision.decisionId,
                d3.decision.decisionId,
                d4.decision.decisionId,
              ],
              deferredFindingIds: [f1.finding.findingId],
              newlyReady: ["after-ab", "after-root"],
              notified: [ROOT, LEAD_A, LEAD_B],
            });
            expect(res.body.planRevision).toBe(res.body.view.plan.revision);
            expect(res.body.view.counts.pendingDecisions).toBe(0);
            expect(res.body.view.decisions.every((d: any) => d.status === "resolved")).toBe(true);
            expect(
              res.body.view.findings.find((f: any) => f.findingId === f1.finding.findingId),
            ).toMatchObject({
              status: "owner_deferred",
              deferredBy: d1.decision.decisionId,
            });
            yield* Deferred.await(gotOps);
            yield* Fiber.interrupt(collector);

            const pending = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pending).toHaveLength(3);

            const rootRow = pending.find((row) => row.threadId === ROOT)!;
            const leadARow = pending.find((row) => row.threadId === LEAD_A)!;
            const leadBRow = pending.find((row) => row.threadId === LEAD_B)!;

            expect(rootRow.subjectId).toBe(`${planId}/batch:${res.body.planRevision}`);
            expect(rootRow.title).toBe("D1:2,D2:2,D3:2,D4:2");
            expect(rootRow.text).toContain("D1: Lead A Q1?");
            expect(rootRow.text).toContain("Choice One (opt-1): Keep it simple");
            expect(rootRow.text).toContain(`Owner-deferred findings: ${f1.finding.findingId}`);
            expect(rootRow.text).toContain("D2: Lead A Q2?");
            expect(rootRow.text).toContain("D3: Lead B Q3?");
            expect(rootRow.text).toContain("D4: Root Q4?");
            expect(rootRow.text).toContain("Newly ready nodes: after-ab, after-root");
            expect(rootRow.text.indexOf("Newly ready nodes: after-ab, after-root")).toBeLessThan(
              rootRow.text.indexOf("D1: Lead A Q1?"),
            );

            expect(leadARow.title).toBe("D1:2,D2:2");
            expect(leadARow.text).toContain("D1: Lead A Q1?");
            expect(leadARow.text).toContain("D2: Lead A Q2?");
            expect(leadARow.text).not.toContain("D3: Lead B Q3?");
            expect(leadARow.text).not.toContain("D4: Root Q4?");
            expect(leadARow.text).toContain("Newly ready nodes: after-ab, after-root");
            expect(leadARow.text.indexOf("Newly ready nodes: after-ab, after-root")).toBeLessThan(
              leadARow.text.indexOf("D1: Lead A Q1?"),
            );

            expect(leadBRow.title).toBe("D3:2");
            expect(leadBRow.text).toContain("D3");
            expect(leadBRow.text).toContain("Use Postgres");
            expect(leadBRow.text).not.toContain("Lead A Q1?");
            expect(leadBRow.text).toContain("Newly ready nodes: after-ab, after-root");

            for (const row of pending) {
              expect((yield* deliver(row))?.state).toBe("sent");
            }
            expect(fake.sent.map((m) => m.threadId)).toEqual([ROOT, LEAD_A, LEAD_B]);

            // Root-only batch enqueues only the 1 Root outbox row.
            const d5 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "Root follow-up?",
            });
            const rootOnly = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                {
                  decisionId: d5.decision.decisionId,
                  expectedRevision: d5.decision.revision,
                  answer: { kind: "custom", text: "Yes" },
                },
              ],
            });
            expect(rootOnly.status).toBe(200);
            expect(rootOnly.body.notified).toEqual([ROOT]);
            const pendingAfterRootOnly = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pendingAfterRootOnly).toHaveLength(1);
            expect(pendingAfterRootOnly[0]!.threadId).toBe(ROOT);
          }),
        );
      },
    );

    it.live(
      "keeps batches strictly atomic: any stale, resolved, missing, or invalid item mutates zero decisions and enqueues zero outbox rows",
      () =>
        runWith({ deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Atomic Batch Plan",
              nodes: [{ nodeId: "work", title: "Work", kind: "review" }],
            });
            const planId = view.plan!.planId;
            const finding = yield* addPlanFinding({
              rootThreadId: ROOT,
              callerId: ROOT,
              planId,
              source: "review",
              severity: "P1",
              summary: "Must not defer on failed batch",
              nodeId: "work",
            });
            const d1 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "First?",
              options: [{ id: "opt-a", label: "Option A" }],
              linkedFindingIds: [finding.finding.findingId],
            });
            const d2 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "Second?",
              options: [{ id: "opt-b", label: "Option B" }],
            });
            const d3 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "Third?",
            });
            const dResolved = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "Already done?",
            });
            const resolvedAlready = (yield* store.plans.resolveDecision(
              planId,
              dResolved.decision.decisionId,
              {
                answer: "done",
                optionId: null,
                deferredFindingIds: [],
                resolvedBy: "session:owner-1",
              },
            ))!;

            const baseRevision = (yield* store.plans.getActive(ROOT))!.revision;
            const validFirst = {
              decisionId: d1.decision.decisionId,
              expectedRevision: d1.decision.revision,
              answer: { kind: "option", optionId: "opt-a" } as const,
              deferLinkedFindings: true,
            };
            const validThird = {
              decisionId: d3.decision.decisionId,
              expectedRevision: d3.decision.revision,
              answer: { kind: "custom", text: "ok" } as const,
            };

            const cases = [
              {
                label: "stale expectedRevision",
                item: {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision + 5,
                  answer: { kind: "option", optionId: "opt-b" },
                },
                status: 409,
                match: { error: "stale", currentRevision: d2.decision.revision },
              },
              {
                label: "already resolved",
                item: {
                  decisionId: dResolved.decision.decisionId,
                  expectedRevision: resolvedAlready.decision.revision,
                  answer: { kind: "custom", text: "again" },
                },
                status: 409,
                match: { error: "conflict", reason: "already_resolved" },
              },
              {
                label: "missing decision",
                item: {
                  decisionId: "D99",
                  expectedRevision: 1,
                  answer: { kind: "custom", text: "missing" },
                },
                status: 404,
                match: { error: "not_found" },
              },
              {
                label: "unknown optionId",
                item: {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "option", optionId: "opt-nope" },
                },
                status: 422,
                match: { error: "bad_request" },
              },
              {
                label: "blank custom answer",
                item: {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "custom", text: "   \t\n" },
                },
                status: 422,
                match: { error: "bad_request" },
              },
              {
                label: "custom answer with note",
                item: {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "custom", text: "ok", note: "nope" },
                },
                status: 422,
                match: { error: "bad_request" },
              },
            ] as const;

            for (const testCase of cases) {
              const res = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
                items: [validFirst, testCase.item, validThird],
              });
              expect(res.status, testCase.label).toBe(testCase.status);
              expect(res.body, testCase.label).toMatchObject(testCase.match);

              for (const pendingDec of [d1.decision, d2.decision, d3.decision]) {
                const current = yield* store.plans.getDecision(planId, pendingDec.decisionId);
                expect(current?.status, `${testCase.label} ${pendingDec.decisionId}`).toBe(
                  "pending",
                );
                expect(current?.revision, `${testCase.label} ${pendingDec.decisionId}`).toBe(
                  pendingDec.revision,
                );
              }
              const findingAfter = yield* store.plans.getFinding(planId, finding.finding.findingId);
              expect(findingAfter?.status, testCase.label).toBe("assigned");
              expect((yield* store.plans.getActive(ROOT))?.revision, testCase.label).toBe(
                baseRevision,
              );
              expect(
                yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50),
                testCase.label,
              ).toHaveLength(0);
            }
          }),
        ),
    );

    it.live(
      "enforces batch request validation (400 empty/duplicate/>24, 413 >384KB) and accepts valid >128KB non-ASCII batches with bounded truncated outbox text",
      () =>
        runWith({ deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Batch Limits Plan",
              nodes: [
                { nodeId: "work", title: "Work", kind: "review" },
                { nodeId: "after-large", title: "After Large", kind: "review" },
              ],
            });
            const planId = view.plan!.planId;

            const emptyRes = yield* postJson(client, resolveBatchUrl(ROOT, planId), { items: [] });
            expect(emptyRes.status).toBe(400);
            expect(emptyRes.body.error).toBe("bad_request");

            const dupRes = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                { decisionId: "D1", expectedRevision: 1, answer: { kind: "custom", text: "a" } },
                { decisionId: "D1", expectedRevision: 1, answer: { kind: "custom", text: "b" } },
              ],
            });
            expect(dupRes.status).toBe(400);
            expect(dupRes.body.error).toBe("bad_request");

            const tooManyRes = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: Array.from({ length: 25 }, (_, i) => ({
                decisionId: `D${i + 1}`,
                expectedRevision: 1,
                answer: { kind: "custom", text: "ok" },
              })),
            });
            expect(tooManyRes.status).toBe(400);
            expect(tooManyRes.body.error).toBe("bad_request");

            const tooLargeRes = yield* client.post(resolveBatchUrl(ROOT, planId), {
              body: HttpBody.text(
                JSON.stringify({
                  items: [
                    {
                      decisionId: "D1",
                      expectedRevision: 1,
                      answer: { kind: "custom", text: "x".repeat(394_000) },
                    },
                  ],
                }),
                "application/json",
              ),
            });
            expect(tooLargeRes.status).toBe(413);
            expect(((yield* tooLargeRes.json) as any).error).toBe("too_large");

            // Resolve and reopen 4 initial decisions so all 24 plan decisions are pending for a full-size non-ASCII batch.
            const initialFour: Array<string> = [];
            for (let i = 0; i < 4; i += 1) {
              const dec = yield* addPlanDecision({
                rootThreadId: ROOT,
                callerId: ROOT,
                canGate: i === 0,
                planId,
                question: `Large batch question ${i + 1}?`,
                ...(i === 0 ? { gates: ["after-large"] } : {}),
              });
              initialFour.push(dec.decision.decisionId);
              yield* store.plans.resolveDecision(planId, dec.decision.decisionId, {
                answer: "temporary",
                optionId: null,
                deferredFindingIds: [],
                resolvedBy: "session:owner-1",
              });
            }
            for (let i = 4; i < 24; i += 1) {
              yield* addPlanDecision({
                rootThreadId: ROOT,
                callerId: ROOT,
                canGate: false,
                planId,
                question: `Large batch question ${i + 1}?`,
              });
            }
            for (const decisionId of initialFour) {
              yield* store.plans.reopenDecision(planId, decisionId, "reset for batch limit test");
            }
            const allPending = yield* store.plans.listDecisions(planId);
            expect(allPending).toHaveLength(24);
            const bigItems = allPending.map((dec, i) => ({
              decisionId: dec.decisionId,
              expectedRevision: dec.revision,
              answer: {
                kind: "custom" as const,
                text: `${String(i + 1).padStart(2, "0")}:${"漢".repeat(1997)}`,
              },
            }));
            const payloadBytes = Buffer.byteLength(JSON.stringify({ items: bigItems }));
            expect(payloadBytes).toBeGreaterThan(128 * 1024);
            expect(payloadBytes).toBeLessThan(384 * 1024);

            const bigRes = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: bigItems,
            });
            expect(bigRes.status).toBe(200);
            expect(bigRes.body.resolvedDecisionIds).toHaveLength(24);
            expect(bigRes.body.newlyReady).toEqual(["after-large"]);
            const pending = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pending).toHaveLength(1);
            const outboxText = pending[0]!.text;
            expect(outboxText.length).toBeLessThanOrEqual(6_000);
            expect(outboxText).toContain("Newly ready nodes: after-large");
            expect(outboxText.indexOf("Newly ready nodes: after-large")).toBeLessThan(
              outboxText.indexOf("D1: Large batch question 1?"),
            );
            expect(
              outboxText.endsWith(
                '\n... [truncated; call t3_orch_plan action="plan_decisions" for full answers]',
              ),
            ).toBe(true);
          }),
        ),
    );

    it.live(
      "deduplicates a shared linked finding deferred across two decisions in the same batch",
      () =>
        runWith({ deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Shared Finding Batch Plan",
              nodes: [{ nodeId: "work", title: "Work", kind: "review" }],
            });
            const planId = view.plan!.planId;
            const shared = yield* addPlanFinding({
              rootThreadId: ROOT,
              callerId: ROOT,
              planId,
              source: "review",
              severity: "P1",
              summary: "Shared finding",
              nodeId: "work",
            });
            const d1 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "First using shared finding?",
              linkedFindingIds: [shared.finding.findingId],
            });
            const d2 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: ROOT,
              canGate: false,
              planId,
              question: "Second using shared finding?",
              linkedFindingIds: [shared.finding.findingId],
            });

            const res = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                {
                  decisionId: d1.decision.decisionId,
                  expectedRevision: d1.decision.revision,
                  answer: { kind: "custom", text: "defer 1" },
                  deferLinkedFindings: true,
                },
                {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "custom", text: "defer 2" },
                  deferLinkedFindings: true,
                },
              ],
            });
            expect(res.status).toBe(200);
            expect(res.body.deferredFindingIds).toEqual([shared.finding.findingId]);
            const d1View = res.body.view.decisions.find(
              (d: any) => d.decisionId === d1.decision.decisionId,
            );
            const d2View = res.body.view.decisions.find(
              (d: any) => d.decisionId === d2.decision.decisionId,
            );
            expect(d1View.deferredFindingIds).toEqual([shared.finding.findingId]);
            expect(d2View.deferredFindingIds).toEqual([]);
            const findingRow = yield* store.plans.getFinding(planId, shared.finding.findingId);
            expect(findingRow).toMatchObject({
              status: "owner_deferred",
              deferredBy: d1.decision.decisionId,
            });
          }),
        ),
    );

    it.live(
      "partial reopen abandons pending batch rows and enqueues deliverable replacements for Root and surviving multi-decision creators",
      () => {
        const fake = baseWorld();
        const LEAD_A = "thread-lead-a";
        fake.child(ROOT, LEAD_A, "task-lead-a");
        return runWith({ fake, deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            yield* store.upsertMember({
              threadId: LEAD_A,
              rootThreadId: ROOT,
              parentThreadId: ROOT,
              depth: 1,
              kind: "subagent",
              taskId: "task-lead-a",
              source: "delegate",
            });
            putMember(LEAD_A, {
              rootThreadId: ROOT,
              depth: 1,
              kind: "subagent",
              roleSlug: null,
              parentThreadId: ROOT,
            });

            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Partial Reopen Batch Plan",
              nodes: [
                { nodeId: "after-d1", title: "After D1", kind: "review" },
                { nodeId: "after-d3", title: "After D3", kind: "review" },
                { nodeId: "after-d1-d3", title: "After D1 and D3", kind: "review" },
              ],
            });
            const planId = view.plan!.planId;
            const d1 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              canGate: true,
              planId,
              nodeId: "dec-1",
              title: "Decision 1",
              question: "First choice?",
              gates: ["after-d1", "after-d1-d3"],
            });
            const d2 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              canGate: false,
              planId,
              nodeId: "dec-2",
              title: "Decision 2",
              question: "Second choice?",
            });
            const d3 = yield* addPlanDecision({
              rootThreadId: ROOT,
              callerId: LEAD_A,
              canGate: true,
              planId,
              nodeId: "dec-3",
              title: "Decision 3",
              question: "Third choice?",
              gates: ["after-d3", "after-d1-d3"],
            });

            const batchRes = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                {
                  decisionId: d1.decision.decisionId,
                  expectedRevision: d1.decision.revision,
                  answer: { kind: "custom", text: "answer-1" },
                },
                {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "custom", text: "answer-2" },
                },
                {
                  decisionId: d3.decision.decisionId,
                  expectedRevision: d3.decision.revision,
                  answer: { kind: "custom", text: "answer-3" },
                },
              ],
            });
            expect(batchRes.status).toBe(200);

            const initialPending = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(initialPending).toHaveLength(2);
            const origRootRow = initialPending.find((r) => r.threadId === ROOT)!;
            const origLeadRow = initialPending.find((r) => r.threadId === LEAD_A)!;
            expect(origRootRow.title).toBe("D1:2,D2:2,D3:2");
            expect(origLeadRow.title).toBe("D1:2,D2:2,D3:2");

            const d3Resolved = batchRes.body.view.decisions.find(
              (d: any) => d.decisionId === d3.decision.decisionId,
            );
            const reopenRes = yield* postJson(
              client,
              reopenUrl(ROOT, planId, d3.decision.decisionId),
              { expectedRevision: d3Resolved.revision },
            );
            expect(reopenRes.status).toBe(200);

            expect(yield* store.getOutbox(origRootRow.commandId)).toMatchObject({
              state: "abandoned",
              lastError: "decision reopened",
            });
            expect(yield* store.getOutbox(origLeadRow.commandId)).toMatchObject({
              state: "abandoned",
              lastError: "decision reopened",
            });

            const replacementRows = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(replacementRows).toHaveLength(2);
            const replRootRow = replacementRows.find((r) => r.threadId === ROOT)!;
            const replLeadRow = replacementRows.find((r) => r.threadId === LEAD_A)!;

            for (const row of [replRootRow, replLeadRow]) {
              expect(row.subjectId).toBe(`${planId}/batch:${reopenRes.body.planRevision}`);
              expect(row.fromRevision).toBe(reopenRes.body.planRevision);
              expect(row.title).toBe("D1:2,D2:2");
              expect(row.text).toContain("Newly ready nodes: after-d1");
              expect(row.text.indexOf("Newly ready nodes: after-d1")).toBeLessThan(
                row.text.indexOf("D1: First choice?"),
              );
              expect(row.text).toContain("answer-1");
              expect(row.text).toContain("answer-2");
              expect(row.text).not.toContain("D3");
              expect(row.text).not.toContain("after-d3");
              expect(row.text).not.toContain("after-d1-d3");
            }

            expect((yield* deliver(replRootRow))?.state).toBe("sent");
            expect((yield* deliver(replLeadRow))?.state).toBe("sent");
            expect(fake.sent.map((m) => m.threadId)).toEqual([ROOT, LEAD_A]);
            expect(fake.sent[0]!.text).toContain("D1: First choice?");
            expect(fake.sent[0]!.text).toContain("D2: Second choice?");
            expect(fake.sent[0]!.text).not.toContain("Third choice?");
          }),
        );
      },
    );

    it.live(
      "reopening the only remaining decision in a batch enqueues zero replacement rows and never abandons a D10 batch when reopening D1",
      () =>
        runWith({ deliverMode: "skip" }, (client) =>
          Effect.gen(function* () {
            const store = yield* OrchStore;
            const view = yield* initPlan({
              rootThreadId: ROOT,
              callerId: ROOT,
              title: "Sequential Reopen Batch Plan",
              nodes: [{ nodeId: "work", title: "Work", kind: "review" }],
            });
            const planId = view.plan!.planId;
            const created = [];
            for (let i = 1; i <= 10; i += 1) {
              const dec = yield* addPlanDecision({
                rootThreadId: ROOT,
                callerId: ROOT,
                canGate: false,
                planId,
                question: `Question ${i}?`,
              });
              created.push(dec.decision);
            }
            const d1 = created[0]!;
            const d2 = created[1]!;
            const d10 = created[9]!;
            expect(d1.decisionId).toBe("D1");
            expect(d2.decisionId).toBe("D2");
            expect(d10.decisionId).toBe("D10");

            const batch12 = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                {
                  decisionId: d1.decisionId,
                  expectedRevision: d1.revision,
                  answer: { kind: "custom", text: "one" },
                },
                {
                  decisionId: d2.decisionId,
                  expectedRevision: d2.revision,
                  answer: { kind: "custom", text: "two" },
                },
              ],
            });
            expect(batch12.status).toBe(200);

            const batch10 = yield* postJson(client, resolveBatchUrl(ROOT, planId), {
              items: [
                {
                  decisionId: d10.decisionId,
                  expectedRevision: d10.revision,
                  answer: { kind: "custom", text: "ten" },
                },
              ],
            });
            expect(batch10.status).toBe(200);

            const pendingInitial = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pendingInitial).toHaveLength(2);
            const row12 = pendingInitial.find((r) => r.title === "D1:2,D2:2")!;
            const row10 = pendingInitial.find((r) => r.title === "D10:2")!;

            const d1Rev = batch12.body.view.decisions.find(
              (d: any) => d.decisionId === "D1",
            ).revision;
            const d2Rev = batch12.body.view.decisions.find(
              (d: any) => d.decisionId === "D2",
            ).revision;
            const d10Rev = batch10.body.view.decisions.find(
              (d: any) => d.decisionId === "D10",
            ).revision;

            // Reopening D1 replaces D1,D2 with D2 only and leaves D10 pending.
            const reopenD1 = yield* postJson(client, reopenUrl(ROOT, planId, "D1"), {
              expectedRevision: d1Rev,
            });
            expect(reopenD1.status).toBe(200);
            expect(yield* store.getOutbox(row12.commandId)).toMatchObject({
              state: "abandoned",
              lastError: "decision reopened",
            });
            expect(yield* store.getOutbox(row10.commandId)).toMatchObject({ state: "pending" });

            const pendingAfterD1 = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pendingAfterD1).toHaveLength(2);
            const rowD2Only = pendingAfterD1.find((r) => r.title === "D2:2")!;
            expect(rowD2Only.subjectId).toBe(`${planId}/batch:${reopenD1.body.planRevision}`);

            // Reopening D2 leaves zero surviving decisions in rowD2Only so zero replacements are enqueued.
            const reopenD2 = yield* postJson(client, reopenUrl(ROOT, planId, "D2"), {
              expectedRevision: d2Rev,
            });
            expect(reopenD2.status).toBe(200);
            expect(yield* store.getOutbox(rowD2Only.commandId)).toMatchObject({
              state: "abandoned",
              lastError: "decision reopened",
            });
            const pendingAfterD2 = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
            expect(pendingAfterD2.map((r) => r.commandId)).toEqual([row10.commandId]);

            // Reopening D10 abandons the 1-decision batch row and leaves zero pending outbox rows.
            const reopenD10 = yield* postJson(client, reopenUrl(ROOT, planId, "D10"), {
              expectedRevision: d10Rev,
            });
            expect(reopenD10.status).toBe(200);
            expect(yield* store.getOutbox(row10.commandId)).toMatchObject({
              state: "abandoned",
              lastError: "decision reopened",
            });
            expect(yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50)).toHaveLength(0);
          }),
        ),
    );
  });

  describe("newlyReady review gating", () => {
    const seedReviewGatedPlan = Effect.gen(function* () {
      const view = yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Review gated",
        nodes: [{ nodeId: "approved", title: "Approved", kind: "build" }],
      });
      const planId = view.plan!.planId;
      const gate = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        nodeId: "dec-gate",
        question: "Go?",
        gates: ["approved"],
      });
      const hotfixGate = yield* addPlanDecision({
        rootThreadId: ROOT,
        callerId: ROOT,
        canGate: true,
        planId,
        nodeId: "dec-hotfix",
        question: "Patch now?",
      });
      yield* approvePlanForTest(ROOT, planId);
      yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: { nodeId: "unreviewed", title: "Unreviewed", kind: "build", dependsOn: ["dec-gate"] },
      });
      yield* addPlanNode({
        rootThreadId: ROOT,
        planId,
        node: {
          nodeId: "fix",
          title: "Fix",
          kind: "hotfix",
          ownedFiles: ["src/fix.ts"],
          dependsOn: ["dec-hotfix"],
        },
      });
      const store = yield* OrchStore;
      const nodes = (yield* store.plans.getPlanView(ROOT)).nodes;
      expect(nodes.filter((n) => n.reviewPending === true).map((n) => n.nodeId)).toEqual([
        "unreviewed",
      ]);
      const current = (yield* store.plans.getSnapshot(planId))!.decisions;
      const revisionOf = (decisionId: string) =>
        current.find((d) => d.decisionId === decisionId)!.revision;
      return {
        planId,
        gate: {
          decisionId: gate.decision.decisionId,
          revision: revisionOf(gate.decision.decisionId),
        },
        hotfixGate: {
          decisionId: hotfixGate.decision.decisionId,
          revision: revisionOf(hotfixGate.decision.decisionId),
        },
      };
    });

    it.live("single resolve announces approved and hotfix nodes but not review-pending ones", () =>
      runWith({ deliverMode: "skip" }, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const seeded = yield* seedReviewGatedPlan;
          const first = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.gate.decisionId),
            {
              expectedRevision: seeded.gate.revision,
              answer: { kind: "custom", text: "Go" },
              deferLinkedFindings: false,
            },
          );
          expect(first.status).toBe(200);
          expect(first.body.newlyReady).toEqual(["approved"]);
          const second = yield* postJson(
            client,
            resolveUrl(ROOT, seeded.planId, seeded.hotfixGate.decisionId),
            {
              expectedRevision: seeded.hotfixGate.revision,
              answer: { kind: "custom", text: "Patch" },
              deferLinkedFindings: false,
            },
          );
          expect(second.status).toBe(200);
          expect(second.body.newlyReady).toEqual(["fix"]);
          const texts = (yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50)).map(
            (row) => row.text,
          );
          expect(texts.some((text) => text.includes("Newly ready nodes: approved"))).toBe(true);
          expect(texts.some((text) => text.includes("Newly ready nodes: fix"))).toBe(true);
          expect(texts.some((text) => text.includes("unreviewed"))).toBe(false);
          expect((yield* getPlanReady(ROOT, seeded.planId)).ready.map((n) => n.nodeId)).toEqual(
            expect.not.arrayContaining(["unreviewed"]),
          );
        }),
      ),
    );

    it.live("batch resolve announces approved and hotfix nodes but not review-pending ones", () =>
      runWith({ deliverMode: "skip" }, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          const seeded = yield* seedReviewGatedPlan;
          const res = yield* postJson(client, resolveBatchUrl(ROOT, seeded.planId), {
            items: [seeded.gate, seeded.hotfixGate].map((item) => ({
              decisionId: item.decisionId,
              expectedRevision: item.revision,
              answer: { kind: "custom", text: "Yes" },
            })),
          });
          expect(res.status).toBe(200);
          expect(res.body.newlyReady).toEqual(["approved", "fix"]);
          const [row] = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 50);
          expect(row!.text).toContain("Newly ready nodes: approved, fix");
          expect(row!.text).not.toContain("unreviewed");
        }),
      ),
    );
  });
});
