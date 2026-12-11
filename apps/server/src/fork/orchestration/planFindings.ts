import * as Effect from "effect/Effect";

import { failInvalid, failStale } from "./plan.ts";
import { findingViewOf, type PlanFindingsPage } from "./planStore.ts";
import {
  PLAN_LIMITS,
  type FindingView,
  type PlanFindingSeverity,
  type PlanFindingStatus,
} from "./planWire.ts";
import { OrchStore } from "./store.ts";

const CURSOR_PATTERN = /^pfd:([1-9][0-9]{0,8})$/;
const DEFAULT_FINDINGS_LIMIT = 50;
const OPEN_STATUSES: ReadonlyArray<PlanFindingStatus> = ["open", "assigned"];

export interface PlanFindingsResult {
  readonly planId: string | null;
  readonly planRevision?: number;
  readonly findings: ReadonlyArray<FindingView>;
  readonly nextCursor?: string;
  readonly counts: PlanFindingsPage["counts"];
}

export const getPlanFindings = Effect.fn("OrchPlanFindings.list")(function* (args: {
  readonly rootThreadId: string;
  readonly planId?: string | undefined;
  readonly status?: PlanFindingStatus | undefined;
  readonly nodeId?: string | undefined;
  readonly severity?: PlanFindingSeverity | undefined;
  readonly cursor?: string | undefined;
  readonly limit?: number | undefined;
}) {
  const match = args.cursor === undefined ? null : CURSOR_PATTERN.exec(args.cursor);
  if (args.cursor !== undefined && match === null) {
    return yield* failInvalid("cursor is not a plan_findings cursor; omit it to start again.");
  }
  const limit = args.limit ?? DEFAULT_FINDINGS_LIMIT;
  if (!Number.isInteger(limit) || limit < 1) {
    return yield* failInvalid("limit must be a positive integer.");
  }
  const store = yield* OrchStore;
  const read = yield* store.transaction(
    Effect.gen(function* () {
      const plan = yield* store.plans.getActive(args.rootThreadId);
      if (args.planId !== undefined && plan?.planId !== args.planId) {
        return yield* failStale("Plan is no longer active.", {
          currentPlanId: plan?.planId ?? null,
        });
      }
      if (plan === null) return null;
      const page = yield* store.plans.listFindings(plan.planId, {
        statuses: args.status === undefined ? OPEN_STATUSES : [args.status],
        nodeId: args.nodeId,
        severity: args.severity,
        afterNumber: match === null ? undefined : Number(match[1]),
        limit: Math.min(limit, PLAN_LIMITS.maxFindings),
      });
      return { plan, page };
    }),
  );
  if (read === null) {
    const empty: PlanFindingsResult = {
      planId: null,
      findings: [],
      counts: { total: 0, open: 0, assigned: 0, resolved: 0, deferred: 0 },
    };
    return empty;
  }
  const { plan, page } = read;
  const last = page.findings.at(-1);
  const result: PlanFindingsResult = {
    planId: plan.planId,
    planRevision: plan.revision,
    findings: page.findings.map(findingViewOf),
    ...(page.hasMore && last !== undefined ? { nextCursor: `pfd:${last.findingId.slice(1)}` } : {}),
    counts: page.counts,
  };
  return result;
});
