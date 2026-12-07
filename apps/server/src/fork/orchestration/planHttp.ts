// @effect-diagnostics-next-line nodeBuiltinImport:off -- deterministic SHA-256 compaction for long creator thread IDs in batch outbox keys.
import * as NodeCrypto from "node:crypto";

import { AuthOrchestrationOperateScope, ThreadId } from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import type * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { resolveMembership } from "./membership.ts";
import { deliver } from "./outbox.ts";
import {
  clearPlanThreadsForRoot,
  failConflict,
  failInvalid,
  failNotFound,
  failStale,
  publishPlanAndDecisions,
  requireLiveRootAndPlan,
  toGateEdges,
  toGateFindings,
  toGateNodes,
  transitiveDependents,
  truncateCodeUnits,
  type PlanError,
} from "./plan.ts";
import { compareUtf8, readySet, validatePlanGate1 } from "./planGate.ts";
import { buildPlanView, parsePlanBatchDecisions, type PlanDecisionRow } from "./planStore.ts";
import {
  ArchivePlanRequest,
  PLAN_API_VERSION,
  PLAN_LIMITS,
  ReopenDecisionRequest,
  ResolveDecisionRequest,
  ResolveDecisionsBatchRequest,
  SetPlanReviewRequest,
  type ArchivePlanResponse,
  type DecisionAnswerInput,
  type ReopenDecisionResponse,
  type ResolveDecisionResponse,
  type ResolveDecisionsBatchItem,
  type ResolveDecisionsBatchResponse,
  type SetPlanReviewResponse,
} from "./planWire.ts";
import { ownerSetPlanReview } from "./planReview.ts";
import { OrchStore, type OutboxRow } from "./store.ts";
import { ORCH_ROUTE, type OrchErrorResponse } from "./wire.ts";

const BODY_LIMIT_BYTES = 16 * 1024;
const BATCH_BODY_LIMIT_BYTES = 384 * 1024;
const OUTBOX_TEXT_MAX_CHARS = 6_000;
const OUTBOX_TRUNCATION_MARKER =
  '\n... [truncated; call t3_orch_plan action="plan_decisions" for full answers]';
const OUTBOX_CREATOR_KEY_MAX_CHARS = 200;
const NO_STORE = { "cache-control": "no-store" };

const OWNER_PROOF_BRAND: unique symbol = Symbol("OwnerProof");

interface OwnerProof {
  readonly [OWNER_PROOF_BRAND]: "owner_http_session";
  readonly sessionId: string;
}

const mintOwnerProof = (sessionId: string): OwnerProof =>
  ({ [OWNER_PROOF_BRAND]: "owner_http_session", sessionId }) as OwnerProof;

const fail = (
  status: number,
  error: OrchErrorResponse["error"],
  message: string,
  extra?: Partial<
    Pick<
      OrchErrorResponse,
      "currentRevision" | "currentPlanId" | "reason" | "affected" | "prerequisites"
    >
  >,
) =>
  HttpServerResponse.jsonUnsafe(
    {
      error,
      message,
      ...(extra?.currentRevision === undefined ? {} : { currentRevision: extra.currentRevision }),
      ...(extra?.currentPlanId === undefined ? {} : { currentPlanId: extra.currentPlanId }),
      ...(extra?.reason === undefined ? {} : { reason: extra.reason }),
      ...(extra?.affected === undefined ? {} : { affected: extra.affected }),
      ...(extra?.prerequisites === undefined ? {} : { prerequisites: extra.prerequisites }),
    } satisfies OrchErrorResponse,
    { status, headers: NO_STORE },
  );

type PlanOk =
  | ResolveDecisionResponse
  | ResolveDecisionsBatchResponse
  | ReopenDecisionResponse
  | ArchivePlanResponse
  | SetPlanReviewResponse;

const ok = (body: PlanOk) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const internal = (message: string) => () => fail(500, "internal", message);

const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);

const authorizeOwner = Effect.fn("orchestration.planHttp.authorizeOwner")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(
    Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, () =>
      Effect.fail(fail(401, "unauthorized", "Sign in again.")),
    ),
    Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, () =>
      Effect.fail(fail(500, "internal", "Could not check the session.")),
    ),
  );
  if (!session.scopes.includes(AuthOrchestrationOperateScope)) {
    return yield* Effect.fail(
      fail(403, "insufficient_scope", `This session lacks ${AuthOrchestrationOperateScope}.`),
    );
  }
  return mintOwnerProof(session.sessionId);
});

const pathThreadId = Effect.fn("orchestration.planHttp.pathThreadId")(function* () {
  const raw = (yield* HttpRouter.params).threadId;
  return yield* decodeThreadId(raw).pipe(
    Effect.mapError(() => fail(400, "bad_request", "threadId is required.")),
  );
});

const pathParam = Effect.fn("orchestration.planHttp.pathParam")(function* (name: string) {
  const raw = (yield* HttpRouter.params)[name];
  if (raw === undefined || raw.length === 0) {
    return yield* Effect.fail(fail(400, "bad_request", `${name} is required.`));
  }
  return yield* Effect.try({
    try: () => decodeURIComponent(raw),
    catch: () => fail(400, "bad_request", `${name} is not valid.`),
  });
});

const readBody = Effect.fn("orchestration.planHttp.readBody")(function* (
  limitBytes: number = BODY_LIMIT_BYTES,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (!/^application\/json\s*(;|$)/i.test(request.headers["content-type"] ?? "")) {
    return yield* Effect.fail(
      fail(415, "unsupported_media_type", "Send the body as application/json."),
    );
  }
  const tooLarge = fail(413, "too_large", "The request body is too large.");
  if (Number(request.headers["content-length"] ?? "0") > limitBytes) {
    return yield* Effect.fail(tooLarge);
  }
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(limitBytes)),
    Effect.mapError((error) =>
      error.reason._tag === "RequestParseError" && error.reason.reason === "BodyTooLarge"
        ? tooLarge
        : fail(400, "bad_request", "The body is not valid JSON."),
    ),
  );
});

const decodedBody = <S extends Schema.Top & { readonly DecodingServices: never }>(
  schema: S,
  limitBytes: number = BODY_LIMIT_BYTES,
) => {
  const decode = Schema.decodeUnknownEffect(schema);
  return readBody(limitBytes).pipe(
    Effect.flatMap((raw) =>
      decode(raw).pipe(
        Effect.mapError(() => fail(400, "bad_request", "The body does not match the request.")),
      ),
    ),
  );
};

const rootOf = Effect.fn("orchestration.planHttp.rootOf")(function* (threadId: string) {
  const membership = yield* resolveMembership(threadId).pipe(
    Effect.mapError(internal("Could not read the thread.")),
  );
  return membership === null
    ? yield* Effect.fail(fail(404, "member_not_found", "That thread is not in an orchestration."))
    : membership;
});

const planFailure = (action: string) => (error: PlanError) => {
  switch (error._tag) {
    case "PlanStale":
      return fail(409, "stale", error.message, {
        ...(error.currentPlanId === undefined ? {} : { currentPlanId: error.currentPlanId }),
        ...(error.currentRevision === undefined ? {} : { currentRevision: error.currentRevision }),
      });
    case "PlanNotFound":
      return fail(404, "not_found", error.message);
    case "PlanConflictError":
      return fail(409, "conflict", error.message, {
        reason: error.reason,
        ...(error.affected === undefined ? {} : { affected: error.affected }),
        ...(error.prerequisites === undefined ? {} : { prerequisites: error.prerequisites }),
      });
    case "PlanInvalid":
      return fail(422, "bad_request", error.message);
    case "PlanForbidden":
      return fail(403, "forbidden", error.message);
    case "OrchStoreError":
      return fail(500, "internal", `Could not ${action}.`);
  }
};

type PlanRouteServices = OrchStore | ThreadManagementService.ThreadManagementService;
type PlanServices = Context.Context<PlanRouteServices>;

const guarded =
  (services: PlanServices) =>
  <R>(
    handler: Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      HttpServerResponse.HttpServerResponse,
      R
    >,
  ) =>
    handler.pipe(
      Effect.provideContext(services),
      Effect.catch((response) => Effect.succeed(response)),
    );

interface ResolvedBatchEntry {
  readonly decision: PlanDecisionRow;
  readonly answer: string;
  readonly deferredFindingIds: ReadonlyArray<string>;
}

const formatValidatedDecisionAnswer = (
  decision: PlanDecisionRow,
  answer: DecisionAnswerInput,
):
  | { readonly ok: true; readonly answerText: string; readonly optionId: string | null }
  | { readonly ok: false; readonly message: string } => {
  if (answer.kind === "option") {
    const selectedOptionId = answer.optionId;
    const matched = decision.options.find((o) => o.id === selectedOptionId);
    if (matched === undefined) {
      return { ok: false, message: `Unknown option "${selectedOptionId}".` };
    }
    const noteTrimmed = answer.note?.trim() ?? "";
    return {
      ok: true,
      optionId: matched.id,
      answerText: truncateCodeUnits(
        noteTrimmed.length > 0
          ? `${matched.label} (${matched.id}): ${noteTrimmed}`
          : `${matched.label} (${matched.id})`,
        PLAN_LIMITS.maxDecisionAnswerStored,
      ),
    };
  }
  if (answer.note !== undefined) {
    return { ok: false, message: "Custom answers cannot include a separate note." };
  }
  const trimmed = answer.text.trim();
  if (trimmed.length === 0) {
    return { ok: false, message: "Custom answer text must not be blank." };
  }
  return {
    ok: true,
    optionId: null,
    answerText: truncateCodeUnits(trimmed, PLAN_LIMITS.maxDecisionAnswerStored),
  };
};

const encodeOutboxCreatorKey = (creatorId: string): string => {
  const encoded = encodeURIComponent(creatorId);
  if (encoded.length <= OUTBOX_CREATOR_KEY_MAX_CHARS) return encoded;
  return `sha256:${NodeCrypto.createHash("sha256").update(creatorId).digest("hex").slice(0, 32)}`;
};

const truncateOutboxText = (text: string): string => {
  if (text.length <= OUTBOX_TEXT_MAX_CHARS) return text;
  const budget = Math.max(0, OUTBOX_TEXT_MAX_CHARS - OUTBOX_TRUNCATION_MARKER.length);
  return `${truncateCodeUnits(text, budget).trimEnd()}${OUTBOX_TRUNCATION_MARKER}`;
};

const formatDecisionOutboxText = (input: {
  readonly planId: string;
  readonly decision: PlanDecisionRow;
  readonly answer: string;
  readonly deferredFindingIds: ReadonlyArray<string>;
  readonly newlyReady: ReadonlyArray<string>;
}): string => {
  const lines: Array<string> = [
    `[Umcode Plan Decision ${input.decision.decisionId} resolved in ${input.planId}]`,
    `Question: ${input.decision.question}`,
    `Owner answer: ${input.answer}`,
  ];
  if (input.deferredFindingIds.length > 0) {
    lines.push(`Owner-deferred findings: ${input.deferredFindingIds.join(", ")}`);
  }
  if (input.newlyReady.length > 0) {
    lines.push(`Newly ready nodes: ${input.newlyReady.join(", ")}`);
  }
  return truncateOutboxText(lines.join("\n"));
};

const formatBatchDecisionTitle = (entries: ReadonlyArray<ResolvedBatchEntry>): string =>
  entries.map((entry) => `${entry.decision.decisionId}:${entry.decision.revision}`).join(",");

const formatBatchDecisionOutboxText = (input: {
  readonly planId: string;
  readonly entries: ReadonlyArray<ResolvedBatchEntry>;
  readonly newlyReady: ReadonlyArray<string>;
}): string => {
  if (input.entries.length === 1) {
    const only = input.entries[0]!;
    return formatDecisionOutboxText({
      planId: input.planId,
      decision: only.decision,
      answer: only.answer,
      deferredFindingIds: only.deferredFindingIds,
      newlyReady: input.newlyReady,
    });
  }
  const ids = input.entries.map((entry) => entry.decision.decisionId).join(", ");
  const lines: Array<string> = [
    `[Umcode Plan Decisions resolved in ${input.planId} (${input.entries.length}): ${ids}]`,
  ];
  if (input.newlyReady.length > 0) {
    lines.push(`Newly ready nodes: ${input.newlyReady.join(", ")}`);
  }
  for (const entry of input.entries) {
    lines.push(
      `${entry.decision.decisionId}: ${entry.decision.question}`,
      `Owner answer: ${entry.answer}`,
    );
    if (entry.deferredFindingIds.length > 0) {
      lines.push(`Owner-deferred findings: ${entry.deferredFindingIds.join(", ")}`);
    }
  }
  return truncateOutboxText(lines.join("\n"));
};

const deliverDecisionOutbox = Effect.fn("OrchPlan.deliverDecisionOutbox")(function* (
  store: OrchStore["Service"],
  outboxRows: ReadonlyArray<OutboxRow>,
  deliverMode?: "fork" | "skip",
) {
  if (deliverMode === "skip" || outboxRows.length === 0) return;
  const threadsOpt = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
  if (Option.isNone(threadsOpt)) return;
  for (const row of outboxRows) {
    yield* deliver(row).pipe(
      Effect.provideService(OrchStore, store),
      Effect.provideService(ThreadManagementService.ThreadManagementService, threadsOpt.value),
      Effect.ignore,
      Effect.forkDetach,
    );
  }
});

const ownerResolveDecision = Effect.fn("OrchPlan.ownerResolveDecision")(function* (
  proof: OwnerProof,
  input: {
    readonly rootThreadId: string;
    readonly planId: string;
    readonly decisionId: string;
    readonly expectedRevision: number;
    readonly answer: DecisionAnswerInput;
    readonly deferLinkedFindings: boolean;
    readonly deliverMode?: "fork" | "skip" | undefined;
  },
): Effect.fn.Return<ResolveDecisionResponse, PlanError, OrchStore> {
  const store = yield* OrchStore;

  const committed = yield* store.withThreadLock(
    input.rootThreadId,
    store.withPlanLock(
      input.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const { plan } = yield* requireLiveRootAndPlan(store, input.rootThreadId, input.planId);
          const decision = yield* store.plans.getDecision(plan.planId, input.decisionId);
          if (decision === null) {
            return yield* failNotFound(`Decision "${input.decisionId}" not found.`);
          }
          if (decision.revision !== input.expectedRevision) {
            return yield* failStale("Decision changed since you opened it.", {
              currentRevision: decision.revision,
            });
          }
          if (decision.status !== "pending") {
            return yield* failConflict("already_resolved", "Decision is already resolved.");
          }

          const beforeSnap = (yield* store.plans.getSnapshot(plan.planId))!;
          const parsedAnswer = formatValidatedDecisionAnswer(decision, input.answer);
          if (!parsedAnswer.ok) {
            return yield* failInvalid(parsedAnswer.message);
          }
          const { answerText, optionId } = parsedAnswer;

          const beforeGate = validatePlanGate1(
            toGateNodes(beforeSnap.nodes),
            toGateEdges(beforeSnap.edges),
            toGateFindings(beforeSnap.findings),
            { ambientFiles: beforeSnap.plan.ambientFiles },
          );
          const beforeReady = new Set(
            readySet(toGateNodes(beforeSnap.nodes), toGateEdges(beforeSnap.edges), beforeGate)
              .ready,
          );

          const openLinked = input.deferLinkedFindings
            ? decision.linkedFindingIds.filter((fid) => {
                const f = beforeSnap.findings.find((item) => item.findingId === fid);
                return f !== undefined && (f.status === "open" || f.status === "assigned");
              })
            : [];

          const resolved = (yield* store.plans.resolveDecision(plan.planId, decision.decisionId, {
            answer: answerText,
            optionId,
            deferredFindingIds: openLinked,
            resolvedBy: proof.sessionId,
          }))!;

          const afterSnap = (yield* store.plans.getSnapshot(plan.planId))!;
          const afterGate = validatePlanGate1(
            toGateNodes(afterSnap.nodes),
            toGateEdges(afterSnap.edges),
            toGateFindings(afterSnap.findings),
            { ambientFiles: afterSnap.plan.ambientFiles },
          );
          const afterReady = readySet(
            toGateNodes(afterSnap.nodes),
            toGateEdges(afterSnap.edges),
            afterGate,
          ).ready;
          const newlyReady = afterReady.filter((id) => !beforeReady.has(id));

          const rev = resolved.decision.revision;
          const encPlan = encodeURIComponent(plan.planId);
          const encDec = encodeURIComponent(decision.decisionId);
          const subjectId = `${plan.planId}/${decision.decisionId}`;
          const text = formatDecisionOutboxText({
            planId: plan.planId,
            decision: resolved.decision,
            answer: answerText,
            deferredFindingIds: resolved.deferredFindingIds,
            newlyReady,
          });

          const outboxRows: Array<OutboxRow> = [];
          const notified: Array<string> = [];
          const rootRow = yield* store.enqueueOutbox({
            commandId: `command:umcode-orch:plan-decision:${encPlan}:${encDec}:${rev}:root`,
            messageId: `message:umcode-orch:plan-decision:${encPlan}:${encDec}:${rev}:root`,
            threadId: input.rootThreadId,
            kind: "plan_decision",
            dedupeKey: `plan_decision:${plan.planId}:${decision.decisionId}:${rev}:root`,
            subjectId,
            fromRevision: rev,
            text,
            createdBy: "user",
          });
          outboxRows.push(rootRow);
          notified.push(input.rootThreadId);

          if (decision.createdBy !== input.rootThreadId) {
            const creatorMember = yield* store.getMember(decision.createdBy);
            if (
              creatorMember !== null &&
              creatorMember.deletedAt === null &&
              creatorMember.rootThreadId === input.rootThreadId
            ) {
              const creatorRow = yield* store.enqueueOutbox({
                commandId: `command:umcode-orch:plan-decision:${encPlan}:${encDec}:${rev}:creator`,
                messageId: `message:umcode-orch:plan-decision:${encPlan}:${encDec}:${rev}:creator`,
                threadId: decision.createdBy,
                kind: "plan_decision",
                dedupeKey: `plan_decision:${plan.planId}:${decision.decisionId}:${rev}:creator`,
                subjectId,
                fromRevision: rev,
                text,
                createdBy: "user",
              });
              outboxRows.push(creatorRow);
              notified.push(decision.createdBy);
            }
          }

          const view = buildPlanView(afterSnap);
          const decisionView = view.decisions.find((d) => d.decisionId === decision.decisionId)!;
          return {
            response: {
              version: PLAN_API_VERSION,
              planRevision: afterSnap.plan.revision,
              decision: decisionView,
              newlyReady,
              notified,
            } satisfies ResolveDecisionResponse,
            outboxRows,
          };
        }),
      ),
    ),
  );

  publishPlanAndDecisions(input.rootThreadId);
  yield* deliverDecisionOutbox(store, committed.outboxRows, input.deliverMode);

  return committed.response;
});

const ownerResolveDecisionsBatch = Effect.fn("OrchPlan.ownerResolveDecisionsBatch")(function* (
  proof: OwnerProof,
  input: {
    readonly rootThreadId: string;
    readonly planId: string;
    readonly items: ReadonlyArray<ResolveDecisionsBatchItem>;
    readonly deliverMode?: "fork" | "skip" | undefined;
  },
): Effect.fn.Return<ResolveDecisionsBatchResponse, PlanError, OrchStore> {
  const store = yield* OrchStore;

  const committed = yield* store.withThreadLock(
    input.rootThreadId,
    store.withPlanLock(
      input.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const { plan } = yield* requireLiveRootAndPlan(store, input.rootThreadId, input.planId);
          if (input.items.length < 1 || input.items.length > PLAN_LIMITS.maxDecisions) {
            return yield* failInvalid(
              `Batch resolve requires between 1 and ${PLAN_LIMITS.maxDecisions} decisions.`,
            );
          }
          const seenDecisionIds = new Set<string>();
          for (const item of input.items) {
            if (seenDecisionIds.has(item.decisionId)) {
              return yield* failInvalid(`Duplicate decision "${item.decisionId}" in batch.`);
            }
            seenDecisionIds.add(item.decisionId);
          }

          const beforeSnap = (yield* store.plans.getSnapshot(plan.planId))!;
          const decisionsById = new Map(beforeSnap.decisions.map((d) => [d.decisionId, d]));
          const findingsById = new Map(beforeSnap.findings.map((f) => [f.findingId, f]));

          // Validate every item before mutating any row so failures stay strictly atomic.
          const validated: Array<{
            readonly item: ResolveDecisionsBatchItem;
            readonly decision: PlanDecisionRow;
            readonly answerText: string;
            readonly optionId: string | null;
          }> = [];
          for (const item of input.items) {
            const decision = decisionsById.get(item.decisionId);
            if (decision === undefined) {
              return yield* failNotFound(`Decision "${item.decisionId}" not found.`);
            }
            if (decision.revision !== item.expectedRevision) {
              return yield* failStale(
                `Decision "${item.decisionId}" changed since you opened it.`,
                {
                  currentRevision: decision.revision,
                },
              );
            }
            if (decision.status !== "pending") {
              return yield* failConflict(
                "already_resolved",
                `Decision "${item.decisionId}" is already resolved.`,
              );
            }
            const parsedAnswer = formatValidatedDecisionAnswer(decision, item.answer);
            if (!parsedAnswer.ok) {
              return yield* failInvalid(parsedAnswer.message);
            }
            validated.push({
              item,
              decision,
              answerText: parsedAnswer.answerText,
              optionId: parsedAnswer.optionId,
            });
          }

          const beforeGate = validatePlanGate1(
            toGateNodes(beforeSnap.nodes),
            toGateEdges(beforeSnap.edges),
            toGateFindings(beforeSnap.findings),
            { ambientFiles: beforeSnap.plan.ambientFiles },
          );
          const beforeReady = new Set(
            readySet(toGateNodes(beforeSnap.nodes), toGateEdges(beforeSnap.edges), beforeGate)
              .ready,
          );

          const deferredFindingSet = new Set<string>();
          const deferredFindingIds: Array<string> = [];
          const resolvedDecisionIds: Array<string> = [];
          const resolvedEntries: Array<ResolvedBatchEntry> = [];

          for (const { item, decision, answerText, optionId } of validated) {
            const openLinked =
              item.deferLinkedFindings === true
                ? decision.linkedFindingIds.filter((fid) => {
                    if (deferredFindingSet.has(fid)) return false;
                    const finding = findingsById.get(fid);
                    return (
                      finding !== undefined &&
                      (finding.status === "open" || finding.status === "assigned")
                    );
                  })
                : [];
            const resolved = (yield* store.plans.resolveDecision(plan.planId, decision.decisionId, {
              answer: answerText,
              optionId,
              deferredFindingIds: openLinked,
              resolvedBy: proof.sessionId,
            }))!;
            for (const fid of resolved.deferredFindingIds) {
              if (!deferredFindingSet.has(fid)) {
                deferredFindingSet.add(fid);
                deferredFindingIds.push(fid);
              }
            }
            resolvedDecisionIds.push(resolved.decision.decisionId);
            resolvedEntries.push({
              decision: resolved.decision,
              answer: answerText,
              deferredFindingIds: resolved.deferredFindingIds,
            });
          }

          const afterSnap = (yield* store.plans.getSnapshot(plan.planId))!;
          const afterGate = validatePlanGate1(
            toGateNodes(afterSnap.nodes),
            toGateEdges(afterSnap.edges),
            toGateFindings(afterSnap.findings),
            { ambientFiles: afterSnap.plan.ambientFiles },
          );
          const afterReady = readySet(
            toGateNodes(afterSnap.nodes),
            toGateEdges(afterSnap.edges),
            afterGate,
          ).ready;
          const newlyReady = afterReady.filter((id) => !beforeReady.has(id));

          const planRev = afterSnap.plan.revision;
          const encPlan = encodeURIComponent(plan.planId);
          const subjectId = `${plan.planId}/batch:${planRev}`;
          const outboxRows: Array<OutboxRow> = [];
          const notified: Array<string> = [];

          const rootRow = yield* store.enqueueOutbox({
            commandId: `command:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:root`,
            messageId: `message:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:root`,
            threadId: input.rootThreadId,
            kind: "plan_decision",
            dedupeKey: `plan_decision_batch:${plan.planId}:${planRev}:root`,
            subjectId,
            fromRevision: planRev,
            title: formatBatchDecisionTitle(resolvedEntries),
            text: formatBatchDecisionOutboxText({
              planId: plan.planId,
              entries: resolvedEntries,
              newlyReady,
            }),
            createdBy: "user",
          });
          outboxRows.push(rootRow);
          notified.push(input.rootThreadId);

          const entriesByCreator = new Map<string, Array<ResolvedBatchEntry>>();
          for (const entry of resolvedEntries) {
            const creatorId = entry.decision.createdBy;
            if (creatorId === input.rootThreadId) continue;
            const list = entriesByCreator.get(creatorId);
            if (list === undefined) {
              entriesByCreator.set(creatorId, [entry]);
            } else {
              list.push(entry);
            }
          }

          for (const [creatorId, creatorEntries] of entriesByCreator) {
            const creatorMember = yield* store.getMember(creatorId);
            if (
              creatorMember !== null &&
              creatorMember.deletedAt === null &&
              creatorMember.rootThreadId === input.rootThreadId
            ) {
              const creatorKey = encodeOutboxCreatorKey(creatorId);
              const creatorRow = yield* store.enqueueOutbox({
                commandId: `command:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:creator:${creatorKey}`,
                messageId: `message:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:creator:${creatorKey}`,
                threadId: creatorId,
                kind: "plan_decision",
                dedupeKey: `plan_decision_batch:${plan.planId}:${planRev}:creator:${creatorKey}`,
                subjectId,
                fromRevision: planRev,
                title: formatBatchDecisionTitle(creatorEntries),
                text: formatBatchDecisionOutboxText({
                  planId: plan.planId,
                  entries: creatorEntries,
                  newlyReady,
                }),
                createdBy: "user",
              });
              outboxRows.push(creatorRow);
              notified.push(creatorId);
            }
          }

          const view = buildPlanView(afterSnap);
          return {
            response: {
              version: PLAN_API_VERSION,
              planRevision: afterSnap.plan.revision,
              resolvedDecisionIds,
              deferredFindingIds,
              newlyReady,
              notified,
              view,
            } satisfies ResolveDecisionsBatchResponse,
            outboxRows,
          };
        }),
      ),
    ),
  );

  publishPlanAndDecisions(input.rootThreadId);
  yield* deliverDecisionOutbox(store, committed.outboxRows, input.deliverMode);

  return committed.response;
});

const ownerReopenDecision = Effect.fn("OrchPlan.ownerReopenDecision")(function* (
  _proof: OwnerProof,
  input: {
    readonly rootThreadId: string;
    readonly planId: string;
    readonly decisionId: string;
    readonly expectedRevision: number;
    readonly deliverMode?: "fork" | "skip" | undefined;
  },
): Effect.fn.Return<ReopenDecisionResponse, PlanError, OrchStore> {
  const store = yield* OrchStore;

  const committed = yield* store.withThreadLock(
    input.rootThreadId,
    store.withPlanLock(
      input.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const { plan } = yield* requireLiveRootAndPlan(store, input.rootThreadId, input.planId);
          const decision = yield* store.plans.getDecision(plan.planId, input.decisionId);
          if (decision === null) {
            return yield* failNotFound(`Decision "${input.decisionId}" not found.`);
          }
          if (decision.revision !== input.expectedRevision) {
            return yield* failStale("Decision changed since you opened it.", {
              currentRevision: decision.revision,
            });
          }
          if (decision.status !== "resolved") {
            return yield* failConflict("not_resolved", "Decision is not resolved.");
          }

          const snap = (yield* store.plans.getSnapshot(plan.planId))!;
          const affectedCandidates = new Set<string>(
            transitiveDependents(decision.nodeId, snap.edges),
          );
          for (const finding of snap.findings) {
            if (
              finding.status === "owner_deferred" &&
              finding.deferredBy === decision.decisionId &&
              finding.nodeId !== null
            ) {
              affectedCandidates.add(finding.nodeId);
            }
          }
          const progressed = snap.nodes
            .filter(
              (n) =>
                affectedCandidates.has(n.nodeId) &&
                (n.status === "running" || n.status === "done" || n.status === "failed"),
            )
            .map((n) => n.nodeId)
            .toSorted(compareUtf8)
            .slice(0, PLAN_LIMITS.maxConflictItems);
          if (progressed.length > 0) {
            return yield* failConflict(
              "downstream_progressed",
              `Cannot reopen "${decision.decisionId}" because downstream or finding-bearing nodes progressed.`,
              { affected: progressed },
            );
          }

          // Owner reopen is explicitly exempt from the 20-pending agent decision cap.
          const reopened = (yield* store.plans.reopenDecision(
            plan.planId,
            decision.decisionId,
            "decision reopened",
          ))!;
          const afterSnap = (yield* store.plans.getSnapshot(plan.planId))!;

          const outboxRows: Array<OutboxRow> = [];
          if (reopened.abandonedBatchRows.length > 0) {
            const decisionsById = new Map(afterSnap.decisions.map((d) => [d.decisionId, d]));
            const survivingByThread = new Map<string, Array<ResolvedBatchEntry>>();
            const seenByThread = new Map<string, Set<string>>();

            for (const abandoned of reopened.abandonedBatchRows) {
              const parsed = parsePlanBatchDecisions(abandoned.title);
              if (parsed === null) continue;
              let list = survivingByThread.get(abandoned.threadId);
              let seen = seenByThread.get(abandoned.threadId);
              for (const entry of parsed) {
                if (entry.decisionId === decision.decisionId) continue;
                if (seen?.has(entry.decisionId)) continue;
                const current = decisionsById.get(entry.decisionId);
                if (
                  current === undefined ||
                  current.status !== "resolved" ||
                  current.revision !== entry.revision ||
                  current.answer === null
                ) {
                  continue;
                }
                if (list === undefined || seen === undefined) {
                  list = [];
                  seen = new Set<string>();
                  survivingByThread.set(abandoned.threadId, list);
                  seenByThread.set(abandoned.threadId, seen);
                }
                seen.add(entry.decisionId);
                list.push({
                  decision: current,
                  answer: current.answer,
                  deferredFindingIds: current.deferredFindingIds,
                });
              }
            }

            if (survivingByThread.size > 0) {
              const afterGate = validatePlanGate1(
                toGateNodes(afterSnap.nodes),
                toGateEdges(afterSnap.edges),
                toGateFindings(afterSnap.findings),
                { ambientFiles: afterSnap.plan.ambientFiles },
              );
              const afterReady = readySet(
                toGateNodes(afterSnap.nodes),
                toGateEdges(afterSnap.edges),
                afterGate,
              ).ready;
              const planRev = afterSnap.plan.revision;
              const encPlan = encodeURIComponent(plan.planId);
              const subjectId = `${plan.planId}/batch:${planRev}`;

              for (const [threadId, survivingEntries] of survivingByThread) {
                if (survivingEntries.length === 0) continue;
                const isRoot = threadId === input.rootThreadId;
                if (!isRoot) {
                  const member = yield* store.getMember(threadId);
                  if (
                    member === null ||
                    member.deletedAt !== null ||
                    member.rootThreadId !== input.rootThreadId
                  ) {
                    continue;
                  }
                }
                const survivingNodeIds = new Set(
                  survivingEntries.map((entry) => entry.decision.nodeId),
                );
                const dependentNodeIds = new Set<string>();
                for (const edge of afterSnap.edges) {
                  if (survivingNodeIds.has(edge.dependsOn)) {
                    dependentNodeIds.add(edge.nodeId);
                  }
                }
                const survivingNewlyReady = afterReady.filter((nodeId) =>
                  dependentNodeIds.has(nodeId),
                );
                const keySuffix = isRoot ? "root" : `creator:${encodeOutboxCreatorKey(threadId)}`;
                const replacementRow = yield* store.enqueueOutbox({
                  commandId: `command:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:${keySuffix}`,
                  messageId: `message:umcode-orch:plan-decision-batch:${encPlan}:${planRev}:${keySuffix}`,
                  threadId,
                  kind: "plan_decision",
                  dedupeKey: `plan_decision_batch:${plan.planId}:${planRev}:${keySuffix}`,
                  subjectId,
                  fromRevision: planRev,
                  title: formatBatchDecisionTitle(survivingEntries),
                  text: formatBatchDecisionOutboxText({
                    planId: plan.planId,
                    entries: survivingEntries,
                    newlyReady: survivingNewlyReady,
                  }),
                  createdBy: "user",
                });
                outboxRows.push(replacementRow);
              }
            }
          }

          const view = buildPlanView(afterSnap);
          const decisionView = view.decisions.find((d) => d.decisionId === decision.decisionId)!;
          return {
            response: {
              version: PLAN_API_VERSION,
              planRevision: afterSnap.plan.revision,
              decision: decisionView,
              reopenedFindings: [...reopened.reopenedFindingIds],
            } satisfies ReopenDecisionResponse,
            outboxRows,
          };
        }),
      ),
    ),
  );

  publishPlanAndDecisions(input.rootThreadId);
  yield* deliverDecisionOutbox(store, committed.outboxRows, input.deliverMode);

  return committed.response;
});

const ownerArchivePlan = Effect.fn("OrchPlan.ownerArchivePlan")(function* (
  _proof: OwnerProof,
  input: {
    readonly rootThreadId: string;
    readonly planId: string;
    readonly expectedRevision: number;
  },
): Effect.fn.Return<ArchivePlanResponse, PlanError, OrchStore> {
  const store = yield* OrchStore;

  const committed = yield* store.withThreadLock(
    input.rootThreadId,
    store.withPlanLock(
      input.rootThreadId,
      store.transaction(
        Effect.gen(function* () {
          const { plan } = yield* requireLiveRootAndPlan(store, input.rootThreadId, input.planId);
          if (plan.revision !== input.expectedRevision) {
            return yield* failStale("Plan changed since you opened it.", {
              currentRevision: plan.revision,
            });
          }
          const running = yield* store.plans.listRunningNodes(plan.planId);
          if (running.length > 0) {
            return yield* failConflict("running", "Cannot archive plan while nodes are running.", {
              affected: running
                .map((n) => n.nodeId)
                .toSorted(compareUtf8)
                .slice(0, PLAN_LIMITS.maxConflictItems),
            });
          }
          const archived = (yield* store.plans.archive(plan.planId, "owner_archive"))!;
          yield* store.plans.abandonDecisionOutbox(plan.planId, "plan archived");
          clearPlanThreadsForRoot(input.rootThreadId);
          return {
            version: PLAN_API_VERSION,
            planId: archived.planId,
            archivedAt: archived.archivedAt!,
          } satisfies ArchivePlanResponse;
        }),
      ),
    ),
  );

  publishPlanAndDecisions(input.rootThreadId);
  return committed;
});

const resolveDecisionsBatchRoute = (services: PlanServices, deliverMode?: "fork" | "skip") =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/decisions/resolve-batch`,
    guarded(services)(
      Effect.gen(function* () {
        const proof = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const body = yield* decodedBody(ResolveDecisionsBatchRequest, BATCH_BODY_LIMIT_BYTES);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerResolveDecisionsBatch(proof, {
          rootThreadId: membership.rootThreadId,
          planId,
          items: body.items,
          deliverMode,
        }).pipe(Effect.mapError(planFailure("resolve the decisions")));
        return ok(result);
      }),
    ),
  );

const resolveDecisionRoute = (services: PlanServices, deliverMode?: "fork" | "skip") =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/decisions/:decisionId/resolve`,
    guarded(services)(
      Effect.gen(function* () {
        const proof = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const decisionId = yield* pathParam("decisionId");
        const body = yield* decodedBody(ResolveDecisionRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerResolveDecision(proof, {
          rootThreadId: membership.rootThreadId,
          planId,
          decisionId,
          expectedRevision: body.expectedRevision,
          answer: body.answer,
          deferLinkedFindings: body.deferLinkedFindings,
          deliverMode,
        }).pipe(Effect.mapError(planFailure("resolve the decision")));
        return ok(result);
      }),
    ),
  );

const reopenDecisionRoute = (services: PlanServices, deliverMode?: "fork" | "skip") =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/decisions/:decisionId/reopen`,
    guarded(services)(
      Effect.gen(function* () {
        const proof = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const decisionId = yield* pathParam("decisionId");
        const body = yield* decodedBody(ReopenDecisionRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerReopenDecision(proof, {
          rootThreadId: membership.rootThreadId,
          planId,
          decisionId,
          expectedRevision: body.expectedRevision,
          deliverMode,
        }).pipe(Effect.mapError(planFailure("reopen the decision")));
        return ok(result);
      }),
    ),
  );

const archivePlanRoute = (services: PlanServices) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/archive`,
    guarded(services)(
      Effect.gen(function* () {
        const proof = yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const body = yield* decodedBody(ArchivePlanRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerArchivePlan(proof, {
          rootThreadId: membership.rootThreadId,
          planId,
          expectedRevision: body.expectedRevision,
        }).pipe(Effect.mapError(planFailure("archive the plan")));
        return ok(result);
      }),
    ),
  );

const setPlanReviewRoute = (services: PlanServices) =>
  HttpRouter.add(
    "POST",
    `${ORCH_ROUTE}/threads/:threadId/plans/:planId/review`,
    guarded(services)(
      Effect.gen(function* () {
        yield* authorizeOwner();
        const threadId = yield* pathThreadId();
        const planId = yield* pathParam("planId");
        const body = yield* decodedBody(SetPlanReviewRequest);
        const membership = yield* rootOf(threadId);
        const result = yield* ownerSetPlanReview({
          rootThreadId: membership.rootThreadId,
          planId,
          action: body.action,
          structuralRevision: body.expectedStructuralRevision,
          reviewGeneration: body.expectedReviewGeneration,
        }).pipe(Effect.mapError(planFailure("update the plan review")));
        return ok({ version: PLAN_API_VERSION, ...result });
      }),
    ),
  );

export const planRoutes = (options?: { readonly deliverMode?: "fork" | "skip" | undefined }) =>
  Layer.unwrap(
    Effect.map(Effect.context<PlanRouteServices>(), (services) =>
      Layer.mergeAll(
        resolveDecisionRoute(services, options?.deliverMode),
        resolveDecisionsBatchRoute(services, options?.deliverMode),
        reopenDecisionRoute(services, options?.deliverMode),
        archivePlanRoute(services),
        setPlanReviewRoute(services),
      ),
    ),
  );

export const planRoutesLayer = planRoutes();
