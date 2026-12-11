import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  canonicalizeNewOwnedPatterns,
  compareUtf8,
  computeGateDelta,
  orderedPairKey,
  parseOwnedPattern,
  validatePlanGate1,
  type GateEdgeInput,
  type GateFindingInput,
  type GateNodeInput,
  type GateValidationResult,
} from "./planGate.ts";
import {
  REVIEW_EXEMPT_KINDS,
  type PlanDecisionRow,
  type PlanEdgeRow,
  type PlanFindingRow,
  type PlanNodePatchInput,
  type PlanNodeRow,
  type PlanRow,
  type PlanSnapshot,
  type ShapeWrite,
} from "./planStore.ts";
import {
  PLAN_INTERFACE_PATTERN,
  PLAN_LIMITS,
  PlanExclusiveResource,
  PlanReviewSlot,
  type PlanNodeKind,
  type PlanNodeStatus,
} from "./planWire.ts";

export class PlanNotFound extends Schema.TaggedError<PlanNotFound>()("PlanNotFound", {
  message: Schema.String,
}) {}

export class PlanInvalid extends Schema.TaggedError<PlanInvalid>()("PlanInvalid", {
  message: Schema.String,
}) {}

export class PlanForbidden extends Schema.TaggedError<PlanForbidden>()("PlanForbidden", {
  message: Schema.String,
}) {}

export const DECISION_ONLY_OWNER =
  "Decision nodes are resolved or reopened by the owner in the Ops dock.";
export const MILESTONE_READ_ONLY = "Compacted milestone node cannot be edited or removed.";
const MILESTONE_ADD_FORBIDDEN = "Milestone nodes are created only by plan_compact.";

const OWNED_JSON_MAX_CHARS = 24_000;
const isReviewSlot = Schema.is(PlanReviewSlot);
const isExclusiveResource = Schema.is(PlanExclusiveResource);

export const failInvalid = (message: string) => Effect.fail(new PlanInvalid({ message }));
export const failForbidden = (message: string) => Effect.fail(new PlanForbidden({ message }));
export const failNotFound = (message: string) => Effect.fail(new PlanNotFound({ message }));

export const toGateNodes = (nodes: ReadonlyArray<PlanNodeRow>): ReadonlyArray<GateNodeInput> =>
  nodes.map((node) => ({
    nodeId: node.nodeId,
    kind: node.kind,
    status: node.status,
    ownedFiles: node.ownedFiles,
    interfacesProduced: node.produces,
    interfacesConsumed: node.consumes,
    launchCount: node.launchCount,
    sortKey: node.sortKey,
    reviewSlot: node.reviewSlot,
    exclusiveResource: node.exclusiveResource,
  }));

export const toGateEdges = (edges: ReadonlyArray<PlanEdgeRow>): ReadonlyArray<GateEdgeInput> =>
  edges.map((edge) => ({ nodeId: edge.nodeId, dependsOn: edge.dependsOn }));

export const toGateFindings = (
  findings: ReadonlyArray<PlanFindingRow>,
): ReadonlyArray<GateFindingInput> =>
  findings.map((finding) => ({
    findingId: finding.findingId,
    nodeId: finding.nodeId,
    status: finding.status,
  }));

const canonicalizeInterfaces = (
  items: ReadonlyArray<string> | undefined,
  field: string,
): Effect.Effect<ReadonlyArray<string>, PlanInvalid> => {
  if (items === undefined || items.length === 0) return Effect.succeed([]);
  const unique = new Set<string>();
  for (const item of items) {
    if (!PLAN_INTERFACE_PATTERN.test(item)) {
      return failInvalid(`Invalid interface name "${item}" in ${field}.`);
    }
    unique.add(item);
  }
  if (unique.size > PLAN_LIMITS.maxInterfacesPerList) {
    return failInvalid(`${field} exceeds ${PLAN_LIMITS.maxInterfacesPerList} interfaces.`);
  }
  return Effect.succeed([...unique].toSorted(compareUtf8));
};

const canonicalizeNodePatterns = (
  kind: PlanNodeKind,
  raw: ReadonlyArray<string> | undefined,
): Effect.Effect<ReadonlyArray<string>, PlanInvalid> => {
  if (raw === undefined || raw.length === 0) return Effect.succeed([]);
  if (kind === "review" || kind === "decision" || kind === "milestone") {
    return failInvalid(`Nodes of kind "${kind}" cannot own files.`);
  }
  if (raw.length > PLAN_LIMITS.maxOwnedFilesPerNode) {
    return failInvalid(`ownedFiles exceeds ${PLAN_LIMITS.maxOwnedFilesPerNode} patterns per node.`);
  }
  const canonical = canonicalizeNewOwnedPatterns(raw);
  if (!canonical.ok) {
    return failInvalid(`Invalid ownedFiles[${canonical.index}]: ${canonical.reason}.`);
  }
  if (JSON.stringify(canonical.patterns).length > OWNED_JSON_MAX_CHARS) {
    return failInvalid(`ownedFiles serialize to more than ${OWNED_JSON_MAX_CHARS} characters.`);
  }
  return Effect.succeed(canonical.patterns);
};

const normalizeNodeSpec = (
  raw: string | null | undefined,
): Effect.Effect<string | null | undefined, PlanInvalid> => {
  if (raw === undefined) return Effect.undefined;
  if (raw === null) return Effect.succeed(null);
  const trimmed = raw.trim();
  if (trimmed.length === 0) return Effect.succeed(null);
  if (trimmed.length > PLAN_LIMITS.maxNodeSpecStored) {
    return failInvalid(`Node spec must be at most ${PLAN_LIMITS.maxNodeSpecStored} characters.`);
  }
  return Effect.succeed(trimmed);
};

export interface GraphLimitNode {
  readonly kind?: PlanNodeKind | undefined;
  readonly status?: PlanNodeStatus | undefined;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly produces: ReadonlyArray<string>;
  readonly consumes: ReadonlyArray<string>;
}

export const checkGraphLimits = (
  nodes: ReadonlyArray<GraphLimitNode>,
  edgeCount: number,
): Effect.Effect<void, PlanInvalid> => {
  if (nodes.length > PLAN_LIMITS.maxNodes) {
    return failInvalid(`Plan cannot exceed ${PLAN_LIMITS.maxNodes} nodes.`);
  }
  if (edgeCount > PLAN_LIMITS.maxEdges) {
    return failInvalid(`Plan cannot exceed ${PLAN_LIMITS.maxEdges} edges.`);
  }
  let totalPatterns = 0;
  let leadingWildcards = 0;
  let totalInterfaces = 0;
  for (const node of nodes) {
    // Landed work cannot collide or re-produce, so only nodes that can still run count toward content caps.
    if (node.status === "done" || node.kind === "milestone") continue;
    totalPatterns += node.ownedFiles.length;
    totalInterfaces += node.produces.length + node.consumes.length;
    for (const raw of node.ownedFiles) {
      const parsed = parseOwnedPattern(raw);
      if (!parsed.ok) return failInvalid(`Invalid ownedFiles pattern "${raw}": ${parsed.reason}.`);
      if (parsed.pattern.hasLeadingWildcard) leadingWildcards += 1;
    }
  }
  if (totalPatterns > PLAN_LIMITS.maxOwnedFilesPerPlan) {
    return failInvalid(
      `Plan cannot exceed ${PLAN_LIMITS.maxOwnedFilesPerPlan} owned file patterns total.`,
    );
  }
  if (leadingWildcards > PLAN_LIMITS.maxLeadingWildcardPatterns) {
    return failInvalid(
      `Plan cannot exceed ${PLAN_LIMITS.maxLeadingWildcardPatterns} leading-wildcard patterns.`,
    );
  }
  if (totalInterfaces > PLAN_LIMITS.maxInterfaceRefsPerPlan) {
    return failInvalid(
      `Plan cannot exceed ${PLAN_LIMITS.maxInterfaceRefsPerPlan} interface references total.`,
    );
  }
  return Effect.void;
};

export const enforceGateWrite = (
  before: GateValidationResult,
  after: GateValidationResult,
): Effect.Effect<void, PlanInvalid> => {
  const delta = computeGateDelta(before, after);
  if (delta.budgetExceeded) {
    return failInvalid(
      "Gate-1 validation exceeded the deterministic work budget; simplify owned file patterns.",
    );
  }
  if (!delta.allowed) {
    return failInvalid(`Gate-1 rejected the write (new errors: ${delta.addedKeys.join(", ")}).`);
  }
  return Effect.void;
};

export interface ShapeAddNodeInput {
  readonly nodeId: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly allowEmpty?: boolean | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly reviewSlot?: string | undefined;
  readonly exclusiveResource?: string | undefined;
}

export interface ShapeAddOpInput {
  readonly op: "add";
  readonly node: ShapeAddNodeInput;
}

export interface ShapeUpdateOpInput {
  readonly op: "update";
  readonly nodeId: string;
  readonly title?: string | undefined;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly allowEmpty?: boolean | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
}

export interface ShapeRemoveOpInput {
  readonly op: "remove";
  readonly nodeId: string;
}

export type ShapeOpInput = ShapeAddOpInput | ShapeUpdateOpInput | ShapeRemoveOpInput;

export interface NormalizeShapeOpOptions {
  readonly prefixErrors?: boolean | undefined;
}

export interface NormalizedNode {
  readonly nodeId: string;
  readonly title: string;
  readonly kind: Exclude<PlanNodeKind, "decision" | "milestone">;
  readonly dependsOn: ReadonlyArray<string>;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly produces: ReadonlyArray<string>;
  readonly consumes: ReadonlyArray<string>;
  readonly allowEmpty: boolean;
  readonly artifactPath: string | null;
  readonly notes: string | null;
  readonly spec: string | null;
  readonly sortKey: number | undefined;
  readonly reviewSlot: string | null;
  readonly exclusiveResource: string | null;
}

export interface NormalizedPatch {
  readonly title?: string | undefined;
  readonly dependsOn?: ReadonlyArray<string> | undefined;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly produces?: ReadonlyArray<string> | undefined;
  readonly consumes?: ReadonlyArray<string> | undefined;
  readonly allowEmpty?: boolean | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly sortKey?: number | undefined;
  readonly reviewSlot?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
}

export interface NormalizedAdd {
  readonly op: "add";
  readonly node: NormalizedNode;
}

export interface NormalizedUpdate {
  readonly op: "update";
  readonly nodeId: string;
  readonly patch: NormalizedPatch;
}

export interface NormalizedRemove {
  readonly op: "remove";
  readonly nodeId: string;
}

export type NormalizedOp = NormalizedAdd | NormalizedUpdate | NormalizedRemove;

export interface ShapeDraft {
  readonly plan: PlanRow;
  readonly nodes: ReadonlyArray<PlanNodeRow>;
  readonly edges: ReadonlyArray<PlanEdgeRow>;
  readonly findings: ReadonlyArray<PlanFindingRow>;
  readonly decisions: ReadonlyArray<PlanDecisionRow>;
}

export interface ShapePlan {
  readonly writes: ReadonlyArray<ShapeWrite>;
  readonly structural: boolean;
  readonly touched: ReadonlyArray<string>;
  readonly removed: ReadonlyArray<string>;
  readonly draft: ShapeDraft;
  readonly reviewDelta: ReadonlySet<string>;
}

export interface ApplyShapeOpsInput {
  readonly snap: PlanSnapshot;
  readonly ops: ReadonlyArray<NormalizedOp>;
  readonly stampCounts: ReadonlyMap<string, number>;
  readonly amendAttemptIds: ReadonlyMap<string, string>;
  readonly inFlight: (attemptId: string) => boolean;
  readonly prefixErrors?: boolean | undefined;
  readonly compactedAliases?: ReadonlyMap<string, string> | undefined;
  readonly landedProducers?: ReadonlyMap<string, ReadonlyArray<string>> | undefined;
}

export const formatOpPrefix = (
  op: {
    readonly op: string;
    readonly nodeId?: string | undefined;
    readonly node?: { readonly nodeId: string } | undefined;
  },
  index: number,
): string => {
  const nodeId = op.op === "add" ? op.node?.nodeId : op.nodeId;
  return nodeId === undefined ? `ops[${index}] ${op.op}` : `ops[${index}] ${op.op} "${nodeId}"`;
};

const withInvalidPrefix = (prefix: string | undefined) =>
  Effect.mapError((error: PlanInvalid) =>
    prefix === undefined ? error : new PlanInvalid({ message: `${prefix}: ${error.message}` }),
  );

const prefixShapeError = (
  error: PlanInvalid | PlanForbidden | PlanNotFound,
  prefix: string,
): PlanInvalid | PlanForbidden | PlanNotFound => {
  const message = `${prefix}: ${error.message}`;
  switch (error._tag) {
    case "PlanInvalid":
      return new PlanInvalid({ message });
    case "PlanForbidden":
      return new PlanForbidden({ message });
    case "PlanNotFound":
      return new PlanNotFound({ message });
  }
};

const withShapePrefix = (prefix: string | undefined) =>
  Effect.mapError((error: PlanInvalid | PlanForbidden | PlanNotFound) =>
    prefix === undefined ? error : prefixShapeError(error, prefix),
  );

const stringArrayEqual = (a: ReadonlyArray<string>, b: ReadonlyArray<string>): boolean => {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
};

const resolveCompactedDeps = (
  deps: ReadonlyArray<string>,
  aliases: ReadonlyMap<string, string>,
): ReadonlyArray<string> =>
  aliases.size === 0
    ? deps
    : [...new Set(deps.map((dep) => aliases.get(dep) ?? dep))].toSorted(compareUtf8);

export interface CarryOverAddNode {
  readonly nodeId: string;
  readonly dependsOn: ReadonlyArray<string>;
}

export const orderCarryOverAdds = <T extends CarryOverAddNode>(
  adds: ReadonlyArray<T>,
  compactedAliases: ReadonlyMap<string, string> = new Map(),
): Effect.Effect<ReadonlyArray<T>, PlanInvalid> => {
  const indexById = new Map<string, number>();
  for (let i = 0; i < adds.length; i++) {
    const nodeId = adds[i]!.nodeId;
    if (indexById.has(nodeId)) return failInvalid(`Duplicate nodeId "${nodeId}" among new nodes.`);
    indexById.set(nodeId, i);
  }
  const dependents: Array<Array<number>> = adds.map(() => []);
  const prereqs: Array<Array<number>> = adds.map(() => []);
  for (let i = 0; i < adds.length; i++) {
    for (const dep of resolveCompactedDeps(adds[i]!.dependsOn, compactedAliases)) {
      const depIdx = indexById.get(dep);
      if (depIdx === undefined || depIdx === i) continue;
      dependents[depIdx]!.push(i);
      prereqs[i]!.push(depIdx);
    }
  }
  const inDegree = prereqs.map((list) => list.length);
  const ready: Array<number> = [];
  for (let i = 0; i < adds.length; i++) if (inDegree[i] === 0) ready.push(i);
  const ordered: Array<T> = [];
  while (ready.length > 0) {
    const idx = ready.shift()!;
    ordered.push(adds[idx]!);
    for (const next of dependents[idx]!) {
      inDegree[next]!--;
      if (inDegree[next] !== 0) continue;
      let at = ready.length;
      while (at > 0 && ready[at - 1]! > next) at--;
      ready.splice(at, 0, next);
    }
  }
  if (ordered.length === adds.length) return Effect.succeed(ordered);
  // Peel off nodes merely downstream of a cycle so the message names only cycle members.
  const remaining = new Set(inDegree.flatMap((deg, i) => (deg > 0 ? [i] : [])));
  let peeled = true;
  while (peeled) {
    peeled = false;
    for (const idx of remaining) {
      if (dependents[idx]!.some((d) => remaining.has(d))) continue;
      remaining.delete(idx);
      peeled = true;
    }
  }
  const cycleIds = [...remaining].map((idx) => adds[idx]!.nodeId).toSorted(compareUtf8);
  return failInvalid(`Cycle detected among new nodes: ${cycleIds.join(", ")}.`);
};

const compactedNodeMessage = (nodeId: string, milestoneId: string): string =>
  `Node "${nodeId}" exists (compacted into "${milestoneId}").`;

const nextSortKey = (nodes: ReadonlyArray<PlanNodeRow>): number =>
  nodes.reduce((max, n) => (n.sortKey > max ? n.sortKey : max), -1) + 1;

const isNodeStructuralDiff = (current: PlanNodeRow, next: PlanNodeRow): boolean =>
  current.title !== next.title ||
  current.spec !== next.spec ||
  current.artifactPath !== next.artifactPath ||
  current.reviewSlot !== next.reviewSlot ||
  current.exclusiveResource !== next.exclusiveResource ||
  !stringArrayEqual(current.ownedFiles, next.ownedFiles) ||
  !stringArrayEqual(current.produces, next.produces) ||
  !stringArrayEqual(current.consumes, next.consumes) ||
  current.allowEmpty !== next.allowEmpty ||
  current.sortKey !== next.sortKey;

// Only edits that can widen or change what a node does need re-review; added deps or a new exclusive hold only delay it.
const isReviewRelevantDiff = (
  current: PlanNodeRow,
  next: PlanNodeRow,
  depsLost: boolean,
): boolean =>
  depsLost ||
  current.spec !== next.spec ||
  !stringArrayEqual(current.ownedFiles, next.ownedFiles) ||
  !stringArrayEqual(current.produces, next.produces) ||
  !stringArrayEqual(current.consumes, next.consumes) ||
  current.allowEmpty !== next.allowEmpty ||
  (current.exclusiveResource !== null && current.exclusiveResource !== next.exclusiveResource);

const normalizeShapeOpImpl = Effect.fn("PlanShape.normalizeShapeOp")(function* (
  op: ShapeOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.fn.Return<NormalizedOp, PlanInvalid> {
  const prefix = (options?.prefixErrors ?? true) ? formatOpPrefix(op, index) : undefined;
  const wrap = withInvalidPrefix(prefix);

  if (op.op === "remove") {
    return { op: "remove", nodeId: op.nodeId };
  }

  if (op.op === "add") {
    const { node } = op;
    if (node.kind === "decision") {
      if (node.exclusiveResource !== undefined) {
        return yield* wrap(
          failInvalid(`exclusiveResource is not valid on decision nodes ("${node.nodeId}").`),
        );
      }
      return yield* wrap(failInvalid("Use decision_add to create decision nodes."));
    }
    if (node.kind === "milestone") {
      return yield* wrap(failInvalid(MILESTONE_ADD_FORBIDDEN));
    }
    if (node.reviewSlot !== undefined) {
      if (node.kind !== "review") {
        return yield* wrap(
          failInvalid(`reviewSlot is only valid on review nodes ("${node.nodeId}").`),
        );
      }
      if (!isReviewSlot(node.reviewSlot)) {
        return yield* wrap(failInvalid(`Invalid reviewSlot "${node.reviewSlot}".`));
      }
    }
    if (node.exclusiveResource !== undefined && !isExclusiveResource(node.exclusiveResource)) {
      return yield* wrap(failInvalid(`Invalid exclusiveResource "${node.exclusiveResource}".`));
    }
    const ownedFiles = yield* wrap(canonicalizeNodePatterns(node.kind, node.ownedFiles));
    const produces = yield* wrap(canonicalizeInterfaces(node.produces, "produces"));
    const consumes = yield* wrap(canonicalizeInterfaces(node.consumes, "consumes"));
    const spec = (yield* wrap(normalizeNodeSpec(node.spec))) ?? null;
    const deps = [...new Set(node.dependsOn ?? [])].toSorted(compareUtf8);
    if (deps.length > PLAN_LIMITS.maxDependsOnPerNode) {
      return yield* wrap(
        failInvalid(`dependsOn exceeds ${PLAN_LIMITS.maxDependsOnPerNode} items.`),
      );
    }
    if (deps.includes(node.nodeId)) {
      return yield* wrap(failInvalid(`Node "${node.nodeId}" cannot depend on itself.`));
    }
    return {
      op: "add",
      node: {
        nodeId: node.nodeId,
        title: node.title,
        kind: node.kind,
        dependsOn: deps,
        ownedFiles,
        produces,
        consumes,
        allowEmpty: node.allowEmpty === true,
        artifactPath: node.artifactPath ?? null,
        notes: node.notes ?? null,
        spec,
        sortKey: node.sortKey,
        reviewSlot: node.reviewSlot ?? null,
        exclusiveResource: node.exclusiveResource ?? null,
      },
    };
  }

  if (op.reviewSlot !== undefined && op.reviewSlot !== null && !isReviewSlot(op.reviewSlot)) {
    return yield* wrap(failInvalid(`Invalid reviewSlot "${op.reviewSlot}".`));
  }
  if (
    op.exclusiveResource !== undefined &&
    op.exclusiveResource !== null &&
    !isExclusiveResource(op.exclusiveResource)
  ) {
    return yield* wrap(failInvalid(`Invalid exclusiveResource "${op.exclusiveResource}".`));
  }
  const ownedFiles =
    op.ownedFiles === undefined
      ? undefined
      : yield* wrap(canonicalizeNodePatterns("lane", op.ownedFiles));
  const produces =
    op.produces === undefined
      ? undefined
      : yield* wrap(canonicalizeInterfaces(op.produces, "produces"));
  const consumes =
    op.consumes === undefined
      ? undefined
      : yield* wrap(canonicalizeInterfaces(op.consumes, "consumes"));
  const spec = yield* wrap(normalizeNodeSpec(op.spec));
  const dependsOn =
    op.dependsOn === undefined ? undefined : [...new Set(op.dependsOn)].toSorted(compareUtf8);
  if (dependsOn !== undefined) {
    if (dependsOn.length > PLAN_LIMITS.maxDependsOnPerNode) {
      return yield* wrap(
        failInvalid(`dependsOn exceeds ${PLAN_LIMITS.maxDependsOnPerNode} items.`),
      );
    }
    if (dependsOn.includes(op.nodeId)) {
      return yield* wrap(failInvalid(`Node "${op.nodeId}" cannot depend on itself.`));
    }
  }
  const patch: NormalizedPatch = {
    ...(op.title === undefined ? {} : { title: op.title }),
    ...(dependsOn === undefined ? {} : { dependsOn }),
    ...(ownedFiles === undefined ? {} : { ownedFiles }),
    ...(produces === undefined ? {} : { produces }),
    ...(consumes === undefined ? {} : { consumes }),
    ...(op.allowEmpty === undefined ? {} : { allowEmpty: op.allowEmpty }),
    ...(op.artifactPath === undefined ? {} : { artifactPath: op.artifactPath }),
    ...(op.notes === undefined ? {} : { notes: op.notes }),
    ...(spec === undefined ? {} : { spec }),
    ...(op.sortKey === undefined ? {} : { sortKey: op.sortKey }),
    ...(op.reviewSlot === undefined ? {} : { reviewSlot: op.reviewSlot }),
    ...(op.exclusiveResource === undefined ? {} : { exclusiveResource: op.exclusiveResource }),
  };
  return { op: "update", nodeId: op.nodeId, patch };
});

export function normalizeShapeOp(
  op: ShapeAddOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.Effect<NormalizedAdd, PlanInvalid>;
export function normalizeShapeOp(
  op: ShapeUpdateOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.Effect<NormalizedUpdate, PlanInvalid>;
export function normalizeShapeOp(
  op: ShapeRemoveOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.Effect<NormalizedRemove, PlanInvalid>;
export function normalizeShapeOp(
  op: ShapeOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.Effect<NormalizedOp, PlanInvalid>;
export function normalizeShapeOp(
  op: ShapeOpInput,
  index: number,
  options?: NormalizeShapeOpOptions,
): Effect.Effect<NormalizedOp, PlanInvalid> {
  return normalizeShapeOpImpl(op, index, options);
}

export const applyShapeOps = Effect.fn("PlanShape.applyShapeOps")(function* (
  input: ApplyShapeOpsInput,
): Effect.fn.Return<ShapePlan, PlanInvalid | PlanForbidden | PlanNotFound> {
  const { snap, ops } = input;
  const prefixErrors = input.prefixErrors ?? true;
  const wrapBatch = withInvalidPrefix(prefixErrors ? "batch" : undefined);

  if (ops.length > PLAN_LIMITS.maxMutateOps) {
    return yield* wrapBatch(
      failInvalid(`Plan mutation cannot exceed ${PLAN_LIMITS.maxMutateOps} operations.`),
    );
  }

  const plan = snap.plan;
  let nodes: Array<PlanNodeRow> = [...snap.nodes];
  let edges: Array<PlanEdgeRow> = [...snap.edges];
  const findings = snap.findings;
  const decisions = snap.decisions;

  const writes: Array<ShapeWrite> = [];
  let structural = false;
  let graphTopologyTouched = false;
  const addedIds = new Set<string>();
  const updatedIds = new Set<string>();
  const touchedOrder: Array<string> = [];
  const removedOrder: Array<string> = [];
  const amendedRunningNodeIds = new Set<string>();
  const compactedAliases = input.compactedAliases ?? new Map<string, string>();
  const reviewDelta = new Set<string>();

  for (let index = 0; index < ops.length; index++) {
    const op = ops[index]!;
    const opPrefix = prefixErrors ? formatOpPrefix(op, index) : undefined;
    const wrapOp = withShapePrefix(opPrefix);

    if (op.op === "add") {
      const node = {
        ...op.node,
        dependsOn: resolveCompactedDeps(op.node.dependsOn, compactedAliases),
      };
      const compactedInto = compactedAliases.get(node.nodeId);
      if (compactedInto !== undefined) {
        return yield* wrapOp(failInvalid(compactedNodeMessage(node.nodeId, compactedInto)));
      }
      if (nodes.some((n) => n.nodeId === node.nodeId)) {
        return yield* wrapOp(failInvalid(`Node "${node.nodeId}" already exists in this plan.`));
      }
      if ((node.kind as PlanNodeKind) === "decision") {
        if (node.exclusiveResource !== null) {
          return yield* wrapOp(
            failInvalid(`exclusiveResource is not valid on decision nodes ("${node.nodeId}").`),
          );
        }
        return yield* wrapOp(failInvalid("Use decision_add to create decision nodes."));
      }
      if ((node.kind as PlanNodeKind) === "milestone") {
        return yield* wrapOp(failInvalid(MILESTONE_ADD_FORBIDDEN));
      }
      if (node.reviewSlot !== null && node.kind !== "review") {
        return yield* wrapOp(
          failInvalid(`reviewSlot is only valid on review nodes ("${node.nodeId}").`),
        );
      }
      if (node.kind === "review" && node.ownedFiles.length > 0) {
        return yield* wrapOp(failInvalid(`Nodes of kind "${node.kind}" cannot own files.`));
      }
      const existingIds = new Set(nodes.map((n) => n.nodeId));
      for (const dep of node.dependsOn) {
        if (dep === node.nodeId) {
          return yield* wrapOp(failInvalid(`Node "${node.nodeId}" cannot depend on itself.`));
        }
        if (!existingIds.has(dep)) {
          return yield* wrapOp(failInvalid(`Dependency "${dep}" does not exist in this plan.`));
        }
      }
      const resolvedSortKey = node.sortKey ?? nextSortKey(nodes);
      const reviewPending = !REVIEW_EXEMPT_KINDS.has(node.kind);
      if (reviewPending) reviewDelta.add(node.nodeId);
      const draftRow: PlanNodeRow = {
        planId: plan.planId,
        nodeId: node.nodeId,
        title: node.title,
        kind: node.kind,
        status: "pending",
        allowEmpty: node.allowEmpty,
        ownedFiles: node.ownedFiles,
        produces: node.produces,
        consumes: node.consumes,
        launchAttemptId: null,
        launchCount: 0,
        dispatchCommandId: null,
        clientRequestAlias: null,
        dispatchEpoch: 0,
        claimedAt: null,
        claimRootHead: null,
        threadId: null,
        lastThreadId: null,
        lastHead: null,
        taskId: null,
        worktreePath: null,
        baseCommitSha: null,
        baseSource: null,
        stampId: null,
        verifiedHeadSha: null,
        doneVia: null,
        attestedSha: null,
        reviewSlot: node.reviewSlot,
        exclusiveResource: node.exclusiveResource,
        reuseThreadId: null,
        baseTree: null,
        artifactPath: node.artifactPath,
        notes: node.notes,
        spec: node.spec,
        sortKey: resolvedSortKey,
        revision: 1,
        createdAt: plan.updatedAt,
        updatedAt: plan.updatedAt,
        startedAt: null,
        finishedAt: null,
        reviewPending,
        compactedInto: null,
      };
      nodes.push(draftRow);
      for (const dep of node.dependsOn) {
        edges.push({ planId: plan.planId, nodeId: node.nodeId, dependsOn: dep });
      }
      structural = true;
      graphTopologyTouched = true;
      addedIds.add(node.nodeId);
      const removedIdx = removedOrder.indexOf(node.nodeId);
      if (removedIdx !== -1) removedOrder.splice(removedIdx, 1);
      if (!touchedOrder.includes(node.nodeId)) touchedOrder.push(node.nodeId);
      writes.push({
        kind: "insertNode",
        input: {
          nodeId: node.nodeId,
          title: node.title,
          kind: node.kind,
          allowEmpty: node.allowEmpty,
          ownedFiles: node.ownedFiles,
          produces: node.produces,
          consumes: node.consumes,
          artifactPath: node.artifactPath,
          notes: node.notes,
          spec: node.spec,
          ...(node.sortKey === undefined ? {} : { sortKey: node.sortKey }),
          reviewSlot: node.reviewSlot,
          exclusiveResource: node.exclusiveResource,
          reviewPending,
        },
        deps: node.dependsOn,
        opIndex: index,
        ...(opPrefix === undefined ? {} : { opPrefix }),
      });
      continue;
    }

    if (op.op === "update") {
      if (updatedIds.has(op.nodeId)) {
        return yield* wrapOp(
          failInvalid(
            `Node "${op.nodeId}" cannot be updated more than once in the same batch; merge the patches.`,
          ),
        );
      }
      const nodeIndex = nodes.findIndex((n) => n.nodeId === op.nodeId);
      if (nodeIndex === -1) {
        const compactedInto = compactedAliases.get(op.nodeId);
        return yield* wrapOp(
          compactedInto === undefined
            ? failNotFound(`Node "${op.nodeId}" not found.`)
            : failInvalid(compactedNodeMessage(op.nodeId, compactedInto)),
        );
      }
      const node = nodes[nodeIndex]!;
      if (node.kind === "milestone") {
        return yield* wrapOp(failInvalid(MILESTONE_READ_ONLY));
      }
      const patch: NormalizedPatch =
        op.patch.dependsOn === undefined
          ? op.patch
          : {
              ...op.patch,
              dependsOn: resolveCompactedDeps(op.patch.dependsOn, compactedAliases),
            };

      if (node.kind === "decision") {
        if (patch.dependsOn !== undefined) {
          const decision = decisions.find((d) => d.nodeId === node.nodeId);
          if (decision !== undefined && decision.status === "pending") {
            return yield* wrapOp(
              failForbidden(
                `${decision.decisionId}'s prerequisites are fixed until the owner answers.`,
              ),
            );
          }
          return yield* wrapOp(failInvalid("Decision node dependencies cannot be modified."));
        }
        if (patch.exclusiveResource !== undefined) {
          return yield* wrapOp(
            failInvalid(`exclusiveResource is not valid on decision nodes ("${node.nodeId}").`),
          );
        }
        if (patch.reviewSlot !== undefined) {
          return yield* wrapOp(
            failInvalid(`reviewSlot is only valid on review nodes ("${node.nodeId}").`),
          );
        }
        if (
          patch.title !== undefined ||
          patch.ownedFiles !== undefined ||
          patch.produces !== undefined ||
          patch.consumes !== undefined ||
          patch.allowEmpty !== undefined ||
          patch.spec !== undefined
        ) {
          return yield* wrapOp(failInvalid("Decision node topology fields cannot be modified."));
        }
      }

      if (node.kind === "review" && patch.ownedFiles !== undefined && patch.ownedFiles.length > 0) {
        return yield* wrapOp(failInvalid(`Nodes of kind "${node.kind}" cannot own files.`));
      }

      if (patch.reviewSlot !== undefined) {
        if (node.kind !== "review") {
          return yield* wrapOp(
            failInvalid(`reviewSlot is only valid on review nodes ("${node.nodeId}").`),
          );
        }
        if (node.status === "running" || node.status === "done") {
          return yield* wrapOp(
            failInvalid(
              `reviewSlot can only change while "${node.nodeId}" is pending, failed, or blocked (it is ${node.status}).`,
            ),
          );
        }
      }

      if (patch.exclusiveResource !== undefined) {
        if (node.status === "running" || node.status === "done") {
          return yield* wrapOp(
            failInvalid(
              `exclusiveResource can only change while "${node.nodeId}" is pending, failed, or blocked (it is ${node.status}).`,
            ),
          );
        }
      }

      const topologyChanged =
        patch.title !== undefined ||
        patch.dependsOn !== undefined ||
        patch.ownedFiles !== undefined ||
        patch.produces !== undefined ||
        patch.consumes !== undefined ||
        patch.allowEmpty !== undefined ||
        patch.spec !== undefined ||
        patch.sortKey !== undefined;

      const amendingRunningOwned =
        node.status === "running" &&
        patch.ownedFiles !== undefined &&
        patch.title === undefined &&
        patch.dependsOn === undefined &&
        patch.produces === undefined &&
        patch.consumes === undefined &&
        patch.allowEmpty === undefined &&
        patch.spec === undefined &&
        patch.sortKey === undefined &&
        patch.reviewSlot === undefined &&
        patch.exclusiveResource === undefined;

      if (
        topologyChanged &&
        (node.status === "done" || (node.status === "running" && !amendingRunningOwned))
      ) {
        return yield* wrapOp(
          failInvalid(
            node.status === "running" && patch.ownedFiles !== undefined
              ? `ownedFiles of running node "${node.nodeId}" can only be edited on their own, without other fields or a status change.`
              : `Topology fields cannot be edited while node "${node.nodeId}" is ${node.status}.`,
          ),
        );
      }

      let amendAttemptId: string | undefined;
      if (amendingRunningOwned) {
        if (node.ownedFiles.length === 0 || patch.ownedFiles.length === 0) {
          return yield* wrapOp(
            failInvalid(
              `Running node "${node.nodeId}" cannot switch between file-owning and fileless; reset it to pending first.`,
            ),
          );
        }
        if (node.launchAttemptId !== null && input.inFlight(node.launchAttemptId)) {
          return yield* wrapOp(
            failInvalid(
              `Launch ${node.launchAttemptId} is still in flight; wait for it to settle.`,
            ),
          );
        }
        const ownedChanged = !stringArrayEqual(node.ownedFiles, patch.ownedFiles);
        amendAttemptId = input.amendAttemptIds.get(node.nodeId);
        if (ownedChanged && amendAttemptId === undefined) {
          return yield* wrapOp(
            failInvalid(
              `Missing amendAttemptId to amend ownedFiles on running node "${node.nodeId}".`,
            ),
          );
        }
        amendedRunningNodeIds.add(node.nodeId);
      }

      let depsChanged = false;
      let depsLost = false;
      if (patch.dependsOn !== undefined) {
        const existingIds = new Set(nodes.map((n) => n.nodeId));
        for (const dep of patch.dependsOn) {
          if (dep === node.nodeId) {
            return yield* wrapOp(failInvalid(`Node "${node.nodeId}" cannot depend on itself.`));
          }
          if (!existingIds.has(dep)) {
            return yield* wrapOp(failInvalid(`Dependency "${dep}" does not exist in this plan.`));
          }
        }
        const currentDeps = resolveCompactedDeps(
          [...new Set(edges.filter((e) => e.nodeId === node.nodeId).map((e) => e.dependsOn))],
          compactedAliases,
        ).toSorted(compareUtf8);
        const nextDepSet = new Set(patch.dependsOn);
        for (const removedDep of currentDeps) {
          if (nextDepSet.has(removedDep)) continue;
          depsLost = true;
          const depNode = nodes.find((n) => n.nodeId === removedDep);
          if (depNode?.kind === "decision") {
            const dec = decisions.find((d) => d.nodeId === removedDep);
            if (dec === undefined || dec.status !== "resolved") {
              return yield* wrapOp(
                failForbidden(
                  `Cannot remove gate into unresolved decision ${dec?.decisionId ?? removedDep}.`,
                ),
              );
            }
          }
        }
        depsChanged = !stringArrayEqual(currentDeps, patch.dependsOn);
      }

      const nextNode: PlanNodeRow = {
        ...node,
        title: patch.title ?? node.title,
        spec: patch.spec !== undefined ? patch.spec : node.spec,
        artifactPath: patch.artifactPath !== undefined ? patch.artifactPath : node.artifactPath,
        notes: patch.notes !== undefined ? patch.notes : node.notes,
        reviewSlot: patch.reviewSlot !== undefined ? patch.reviewSlot : node.reviewSlot,
        exclusiveResource:
          patch.exclusiveResource !== undefined ? patch.exclusiveResource : node.exclusiveResource,
        ownedFiles: patch.ownedFiles ?? node.ownedFiles,
        produces: patch.produces ?? node.produces,
        consumes: patch.consumes ?? node.consumes,
        allowEmpty: patch.allowEmpty ?? node.allowEmpty,
        sortKey: patch.sortKey ?? node.sortKey,
        revision: node.revision + 1,
      };
      if (
        !REVIEW_EXEMPT_KINDS.has(node.kind) &&
        !amendingRunningOwned &&
        isReviewRelevantDiff(node, nextNode, depsLost)
      ) {
        reviewDelta.add(node.nodeId);
        nodes[nodeIndex] = { ...nextNode, reviewPending: true };
      } else {
        nodes[nodeIndex] = nextNode;
      }
      if (isNodeStructuralDiff(node, nextNode) || depsChanged) {
        structural = true;
      }
      if (
        patch.dependsOn !== undefined ||
        patch.ownedFiles !== undefined ||
        patch.produces !== undefined ||
        patch.consumes !== undefined
      ) {
        graphTopologyTouched = true;
      }
      if (patch.dependsOn !== undefined) {
        edges = [
          ...edges.filter((e) => e.nodeId !== node.nodeId),
          ...patch.dependsOn.map((dependsOn) => ({
            planId: plan.planId,
            nodeId: node.nodeId,
            dependsOn,
          })),
        ];
      }
      updatedIds.add(node.nodeId);
      if (!touchedOrder.includes(node.nodeId)) touchedOrder.push(node.nodeId);

      const storePatch: PlanNodePatchInput = {
        ...(amendAttemptId === undefined ? {} : { amendAttemptId }),
        ...(patch.title === undefined ? {} : { title: patch.title }),
        ...(patch.allowEmpty === undefined ? {} : { allowEmpty: patch.allowEmpty }),
        ...(patch.ownedFiles === undefined ? {} : { ownedFiles: patch.ownedFiles }),
        ...(patch.produces === undefined ? {} : { produces: patch.produces }),
        ...(patch.consumes === undefined ? {} : { consumes: patch.consumes }),
        ...(patch.artifactPath === undefined ? {} : { artifactPath: patch.artifactPath }),
        ...(patch.notes === undefined ? {} : { notes: patch.notes }),
        ...(patch.spec === undefined ? {} : { spec: patch.spec }),
        ...(patch.sortKey === undefined ? {} : { sortKey: patch.sortKey }),
        ...(patch.reviewSlot === undefined ? {} : { reviewSlot: patch.reviewSlot }),
        ...(patch.exclusiveResource === undefined
          ? {}
          : { exclusiveResource: patch.exclusiveResource }),
        expectedStatus: node.status,
        expectedAttemptId: node.launchAttemptId,
        expectedEpoch: node.dispatchEpoch,
      };
      writes.push({
        kind: "patchNode",
        nodeId: node.nodeId,
        patch: storePatch,
        ...(patch.dependsOn === undefined ? {} : { deps: patch.dependsOn }),
        opIndex: index,
        ...(opPrefix === undefined ? {} : { opPrefix }),
      });
      continue;
    }

    if (addedIds.has(op.nodeId)) {
      return yield* wrapOp(
        failInvalid(`Cannot remove node "${op.nodeId}" added earlier in the same batch.`),
      );
    }
    const node = nodes.find((n) => n.nodeId === op.nodeId);
    if (node === undefined) {
      const compactedInto = compactedAliases.get(op.nodeId);
      return yield* wrapOp(
        compactedInto === undefined
          ? failNotFound(`Node "${op.nodeId}" not found.`)
          : failInvalid(compactedNodeMessage(op.nodeId, compactedInto)),
      );
    }
    if (node.kind === "decision") {
      return yield* wrapOp(failForbidden(DECISION_ONLY_OWNER));
    }
    if (node.kind === "milestone") {
      return yield* wrapOp(failInvalid(MILESTONE_READ_ONLY));
    }
    if (node.status === "running" || node.status === "done") {
      return yield* wrapOp(failInvalid(`Cannot remove ${node.status} node "${node.nodeId}".`));
    }
    const dependents = edges.filter((e) => e.dependsOn === node.nodeId);
    if (dependents.length > 0) {
      return yield* wrapOp(
        failInvalid(
          `Cannot remove "${node.nodeId}"; depended on by: ${dependents.map((e) => e.nodeId).join(", ")}.`,
        ),
      );
    }
    const attachedFindings = findings.filter((f) => f.nodeId === node.nodeId);
    if (attachedFindings.length > 0) {
      return yield* wrapOp(
        failInvalid(
          `Cannot remove "${node.nodeId}" because findings reference it: ${attachedFindings.map((f) => f.findingId).join(", ")}.`,
        ),
      );
    }
    const stampCount = input.stampCounts.get(node.nodeId) ?? 0;
    if (stampCount > 0) {
      return yield* wrapOp(
        failInvalid(`Cannot remove "${node.nodeId}" because it has verification stamps.`),
      );
    }
    for (const edge of edges) {
      if (edge.nodeId !== node.nodeId) continue;
      const target = nodes.find((n) => n.nodeId === edge.dependsOn);
      if (target?.kind === "decision") {
        const dec = decisions.find((d) => d.nodeId === target.nodeId);
        if (dec === undefined || dec.status !== "resolved") {
          return yield* wrapOp(
            failForbidden(
              `Cannot remove "${node.nodeId}" while it is gated by unresolved decision ${dec?.decisionId ?? target.nodeId}.`,
            ),
          );
        }
      }
    }
    nodes = nodes.filter((n) => n.nodeId !== node.nodeId);
    edges = edges.filter((e) => e.nodeId !== node.nodeId && e.dependsOn !== node.nodeId);
    reviewDelta.delete(node.nodeId);
    structural = true;
    graphTopologyTouched = true;
    const touchedIdx = touchedOrder.indexOf(node.nodeId);
    if (touchedIdx !== -1) touchedOrder.splice(touchedIdx, 1);
    if (!removedOrder.includes(node.nodeId)) removedOrder.push(node.nodeId);
    writes.push({
      kind: "removeNode",
      nodeId: node.nodeId,
      opIndex: index,
      ...(opPrefix === undefined ? {} : { opPrefix }),
    });
  }

  if (graphTopologyTouched) {
    yield* wrapBatch(checkGraphLimits(nodes, edges.length));
    const beforeGate = validatePlanGate1(
      toGateNodes(snap.nodes),
      toGateEdges(snap.edges),
      toGateFindings(snap.findings),
      { ambientFiles: snap.plan.ambientFiles, landedProducers: snap.landedProducers },
    );
    const afterGate = validatePlanGate1(
      toGateNodes(nodes),
      toGateEdges(edges),
      toGateFindings(findings),
      {
        ambientFiles: plan.ambientFiles,
        landedProducers:
          input.landedProducers === undefined
            ? snap.landedProducers
            : new Map([...snap.landedProducers, ...input.landedProducers]),
      },
    );
    // Run before enforceGateWrite so running-lane file overlap keeps its specific message.
    for (const amendedId of amendedRunningNodeIds) {
      const amended = nodes.find((n) => n.nodeId === amendedId);
      if (
        amended === undefined ||
        amended.status !== "running" ||
        amended.ownedFiles.length === 0
      ) {
        continue;
      }
      const runningConflict = nodes.find(
        (other) =>
          other.nodeId !== amendedId &&
          other.status === "running" &&
          other.ownedFiles.length > 0 &&
          afterGate.pairOverlaps.get(orderedPairKey(amendedId, other.nodeId)) === true,
      );
      if (runningConflict !== undefined) {
        return yield* wrapBatch(
          failInvalid(
            `ownedFiles overlap with running node "${runningConflict.nodeId}"; running lanes cannot share files.`,
          ),
        );
      }
    }
    yield* wrapBatch(enforceGateWrite(beforeGate, afterGate));
  }

  return {
    writes,
    structural,
    touched: touchedOrder,
    removed: removedOrder,
    draft: { plan, nodes, edges, findings, decisions },
    reviewDelta,
  };
});
