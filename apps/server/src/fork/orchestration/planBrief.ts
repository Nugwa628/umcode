import { compareUtf8 } from "./planGate.ts";
import {
  PLAN_LIMITS,
  type PlanBaseSource,
  type PlanCounts,
  type PlanDecisionStatus,
  type PlanFindingSeverity,
  type PlanFindingStatus,
  type PlanNodeKind,
  type PlanNodeStatus,
  type Policy,
} from "./planWire.ts";

export const BRIEF_LIST_MAX_LINES = 40;
export const PLAN_STATUS_LINE_MAX_CHARS = 220;

const SEVERITY_RANK: Readonly<Record<PlanFindingSeverity, number>> = {
  P0: 0,
  P1: 1,
  P2: 2,
  info: 3,
};

export interface PlanBriefNode {
  readonly nodeId: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly status: PlanNodeStatus;
  readonly ownedFiles: ReadonlyArray<string>;
  readonly produces: ReadonlyArray<string>;
  readonly consumes: ReadonlyArray<string>;
  readonly allowEmpty?: boolean | undefined;
  readonly baseCommitSha?: string | null | undefined;
  readonly baseSource?: PlanBaseSource | null | undefined;
  readonly verifiedHeadSha?: string | null | undefined;
  readonly verifiedCommitSha?: string | null | undefined;
  readonly attestedSha?: string | null | undefined;
  readonly artifactPath?: string | null | undefined;
  readonly notes?: string | null | undefined;
  readonly spec?: string | null | undefined;
  readonly launchCount?: number | undefined;
  readonly sortKey?: number | undefined;
  readonly exclusiveResource?: string | null | undefined;
}

export interface PlanBriefEdge {
  readonly nodeId: string;
  readonly dependsOn: string;
}

export interface PlanBriefFinding {
  readonly findingId: string;
  readonly severity: PlanFindingSeverity;
  readonly summary: string;
  readonly nodeId: string | null;
  readonly status: PlanFindingStatus;
}

export interface PlanBriefInput {
  readonly planId: string;
  readonly planTitle: string;
  readonly nodeId: string;
  readonly workspace?:
    | { readonly path: string; readonly branch?: string | null | undefined }
    | undefined;
  readonly nodes: ReadonlyArray<PlanBriefNode>;
  readonly edges: ReadonlyArray<PlanBriefEdge>;
  readonly findings: ReadonlyArray<PlanBriefFinding>;
  readonly policy: Policy;
  readonly compactedProducers?: ReadonlyArray<PlanBriefCompactedProducer> | undefined;
}

export interface PlanTreeNode {
  readonly nodeId: string;
  readonly title: string;
  readonly kind: PlanNodeKind;
  readonly status: PlanNodeStatus;
  readonly sortKey: number;
  readonly ownedFiles?: ReadonlyArray<string> | undefined;
  readonly threadId?: string | null | undefined;
  readonly baseCommitSha?: string | null | undefined;
  readonly baseSource?: PlanBaseSource | null | undefined;
  readonly verifiedHeadSha?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
  readonly reviewPending?: boolean | undefined;
}

export interface PlanTreeHoldInfo {
  readonly heldBy: string;
  readonly reason: "files" | "slot" | "resource";
  readonly key?: string | undefined;
}

export interface PlanTreeDecision {
  readonly decisionId: string;
  readonly nodeId: string;
  readonly status: PlanDecisionStatus;
  readonly question?: string | undefined;
}

export interface PlanTreeInput {
  readonly planId: string;
  readonly title: string;
  readonly revision?: number | undefined;
  readonly nodes: ReadonlyArray<PlanTreeNode>;
  readonly edges: ReadonlyArray<PlanBriefEdge>;
  readonly counts: PlanCounts;
  readonly readyNodeIds?: ReadonlyArray<string> | undefined;
  readonly findings?: ReadonlyArray<PlanBriefFinding> | undefined;
  readonly decisions?: ReadonlyArray<PlanTreeDecision> | undefined;
  readonly heldBy?: ReadonlyMap<string, PlanTreeHoldInfo> | undefined;
  readonly includeDone?: boolean | undefined;
}

export interface PlanBriefCompactedProducer {
  readonly nodeId: string;
  readonly title: string;
  readonly produces: ReadonlyArray<string>;
  readonly notes: string | null;
}

const formatHoldWait = (info: PlanTreeHoldInfo): string => {
  switch (info.reason) {
    case "resource":
      return `waits on resource ${info.key} (held by ${info.heldBy})`;
    case "slot":
      return `waits on slot ${info.key} (held by ${info.heldBy})`;
    case "files":
      return `waits on files (held by ${info.heldBy})`;
  }
};

const truncateCodeUnits = (text: string, maxChars: number): string => {
  if (text.length <= maxChars) return text;
  if (maxChars <= 0) return "";
  let end = maxChars;
  const last = text.charCodeAt(end - 1);
  if (last >= 0xd800 && last <= 0xdbff) end -= 1;
  return text.slice(0, end);
};

const formatBaseLabel = (node: PlanBriefNode): string => {
  if (
    node.baseCommitSha != null &&
    (node.baseSource === "prepared" || node.baseSource === "manual")
  ) {
    return `base ${node.baseCommitSha.slice(0, 12)} (${node.baseSource})`;
  }
  if (node.baseSource === "unknown") {
    return "base unknown (supply baseRef)";
  }
  return "base pending";
};

const capListLines = (lines: ReadonlyArray<string>): ReadonlyArray<string> => {
  if (lines.length <= BRIEF_LIST_MAX_LINES) return lines;
  const shown = lines.slice(0, BRIEF_LIST_MAX_LINES - 1);
  const remaining = lines.length - shown.length;
  return [...shown, `- ... (+${remaining} more)`];
};

const reachableFrom = (
  start: string,
  adjacency: ReadonlyMap<string, ReadonlyArray<string>>,
): ReadonlySet<string> => {
  const visited = new Set<string>();
  const stack: Array<string> = [...(adjacency.get(start) ?? [])];
  while (stack.length > 0) {
    const current = stack.pop()!;
    if (visited.has(current)) continue;
    visited.add(current);
    for (const next of adjacency.get(current) ?? []) {
      if (!visited.has(next)) stack.push(next);
    }
  }
  return visited;
};

const compareBySortKeyThenId = (
  a: { readonly sortKey: number; readonly nodeId: string },
  b: { readonly sortKey: number; readonly nodeId: string },
): number => {
  if (a.sortKey !== b.sortKey) return a.sortKey - b.sortKey;
  return compareUtf8(a.nodeId, b.nodeId);
};

export const renderPlanBrief = (input: PlanBriefInput): string => {
  const nodeById = new Map<string, PlanBriefNode>();
  for (const node of input.nodes) {
    nodeById.set(node.nodeId, node);
  }
  const target = nodeById.get(input.nodeId);
  if (target === undefined) {
    throw new Error(`Plan node "${input.nodeId}" not found in plan "${input.planId}".`);
  }

  const depsOf = new Map<string, Array<string>>();
  const dependentsOf = new Map<string, Array<string>>();
  for (const edge of input.edges) {
    if (!nodeById.has(edge.nodeId) || !nodeById.has(edge.dependsOn)) continue;
    const deps = depsOf.get(edge.nodeId) ?? [];
    deps.push(edge.dependsOn);
    depsOf.set(edge.nodeId, deps);
    const rev = dependentsOf.get(edge.dependsOn) ?? [];
    rev.push(edge.nodeId);
    dependentsOf.set(edge.dependsOn, rev);
  }

  const ancestors = reachableFrom(target.nodeId, depsOf);
  const descendants = reachableFrom(target.nodeId, dependentsOf);

  const producersByInterface = new Map<string, Array<PlanBriefNode>>();
  for (const node of input.nodes) {
    for (const iface of node.produces) {
      const list = producersByInterface.get(iface) ?? [];
      list.push(node);
      producersByInterface.set(iface, list);
    }
  }
  for (const list of producersByInterface.values()) {
    list.sort((a, b) => compareUtf8(a.nodeId, b.nodeId));
  }

  const compactedProducersByInterface = new Map<string, Array<PlanBriefCompactedProducer>>();
  for (const producer of input.compactedProducers ?? []) {
    for (const iface of producer.produces) {
      const list = compactedProducersByInterface.get(iface) ?? [];
      list.push(producer);
      compactedProducersByInterface.set(iface, list);
    }
  }
  for (const list of compactedProducersByInterface.values()) {
    list.sort((a, b) => compareUtf8(a.nodeId, b.nodeId));
  }

  const sections: Array<string> = [];

  const headerMeta = [
    `plan: ${input.planId} (${input.planTitle})`,
    `kind: ${target.kind}`,
    `status: ${target.status}`,
    formatBaseLabel(target),
    ...(target.allowEmpty ? ["allow_empty: true"] : []),
  ].join(" | ");
  sections.push(`## Plan Scope: ${target.nodeId} (${target.title})\n${headerMeta}`);

  if (target.kind === "hotfix") {
    sections.push(
      "Hotfix: an urgent fix outside the reviewed plan; keep the change minimal and inside owned_files.",
    );
  }

  if (target.exclusiveResource != null) {
    sections.push(
      `Exclusive resource: ${target.exclusiveResource}. No other node of this plan runs while you hold it; release it by finishing.`,
    );
  }

  if (input.workspace !== undefined) {
    const branch = input.workspace.branch == null ? "" : ` (branch \`${input.workspace.branch}\`)`;
    sections.push(
      [
        "### shared_workspace",
        `- You work in the shared checkout \`${input.workspace.path}\`${branch}.`,
        "- Other lanes edit sibling files concurrently in this same checkout.",
        "- Do not run `git commit`, `git stash`, `git checkout`, `git reset`, `git clean` or `git restore`, and do not touch files outside owned_files.",
        "- The coordinator commits at wave barriers. Ignored files are not verified.",
      ].join("\n"),
    );
  }

  const ownedSorted = [...new Set(target.ownedFiles)].toSorted(compareUtf8);
  const ownedLines =
    ownedSorted.length === 0
      ? ["- (none)"]
      : capListLines(ownedSorted.map((pattern) => `- \`${pattern}\``));
  sections.push(`### owned_files\n${ownedLines.join("\n")}`);

  if (target.produces.length > 0) {
    const producedSorted = [...new Set(target.produces)].toSorted(compareUtf8);
    const producedLines = capListLines(producedSorted.map((iface) => `- \`${iface}\``));
    sections.push(`### interfaces_produced\n${producedLines.join("\n")}`);
  }

  const consumedSorted = [...new Set(target.consumes)].toSorted(compareUtf8);
  const consumedLines =
    consumedSorted.length === 0
      ? ["- (none)"]
      : capListLines(
          consumedSorted.map((iface) => {
            const producers = producersByInterface.get(iface) ?? [];
            if (producers.length === 0) {
              const landed = compactedProducersByInterface.get(iface) ?? [];
              if (landed.length === 0) return `- \`${iface}\`: producer: (none)`;
              return `- \`${iface}\`: ${landed
                .map((producer) => {
                  const note =
                    producer.notes != null && producer.notes.trim().length > 0
                      ? `, notes: ${producer.notes.trim()}`
                      : "";
                  return `producer: ${producer.nodeId} (${producer.title}, landed, compacted${note})`;
                })
                .join("; ")}`;
            }
            const formatted = producers.map((producer) => {
              const parts = [`producer: ${producer.nodeId} (${producer.status})`];
              if (producer.artifactPath != null) {
                parts.push(`artifact: \`${producer.artifactPath}\``);
              }
              if (input.workspace !== undefined) {
                parts.push(
                  producer.attestedSha != null
                    ? `commit: ${producer.attestedSha.slice(0, 12)}`
                    : producer.verifiedHeadSha != null
                      ? "commit: uncommitted in shared workspace"
                      : "commit: pending",
                );
                return parts.join(", ");
              }
              const commit =
                producer.verifiedCommitSha ??
                producer.verifiedHeadSha ??
                producer.attestedSha ??
                producer.baseCommitSha ??
                null;
              parts.push(`commit: ${commit === null ? "pending" : commit.slice(0, 12)}`);
              return parts.join(", ");
            });
            return `- \`${iface}\`: ${formatted.join("; ")}`;
          }),
        );
  sections.push(`### interfaces_consumed\n${consumedLines.join("\n")}`);

  const assignedFindings = input.findings
    .filter(
      (finding) =>
        finding.nodeId === target.nodeId &&
        (finding.status === "open" || finding.status === "assigned"),
    )
    .toSorted((a, b) => {
      const rankDiff = SEVERITY_RANK[a.severity] - SEVERITY_RANK[b.severity];
      if (rankDiff !== 0) return rankDiff;
      return compareUtf8(a.findingId, b.findingId);
    });
  const findingLines =
    assignedFindings.length === 0
      ? ["- (none)"]
      : capListLines(
          assignedFindings.map(
            (finding) => `- [${finding.findingId}] (${finding.severity}) ${finding.summary}`,
          ),
        );
  sections.push(`### findings\n${findingLines.join("\n")}`);

  const doNotTouchOwners = new Map<string, Set<string>>();
  for (const other of input.nodes) {
    if (other.nodeId === target.nodeId) continue;
    if (other.ownedFiles.length === 0) continue;
    const isConcurrent = !ancestors.has(other.nodeId) && !descendants.has(other.nodeId);
    const isActiveOther = other.status === "running" || (isConcurrent && other.status !== "done");
    if (!isActiveOther) continue;
    for (const pattern of other.ownedFiles) {
      const owners = doNotTouchOwners.get(pattern) ?? new Set<string>();
      owners.add(other.nodeId);
      doNotTouchOwners.set(pattern, owners);
    }
  }
  const doNotTouchEntries = [...doNotTouchOwners.entries()].toSorted(([a], [b]) =>
    compareUtf8(a, b),
  );
  const doNotTouchLines =
    doNotTouchEntries.length === 0
      ? ["- (none)"]
      : capListLines(
          doNotTouchEntries.map(([pattern, owners]) => {
            const ownerList = [...owners].toSorted(compareUtf8).join(", ");
            return `- \`${pattern}\` (owned by ${ownerList})`;
          }),
        );
  sections.push(`### do-not-touch\n${doNotTouchLines.join("\n")}`);

  const policyLinesRaw: Array<string> = [];
  for (const builtin of [...new Set(input.policy.builtins)].toSorted(compareUtf8)) {
    policyLinesRaw.push(`- builtin \`${builtin}\``);
  }
  for (const rule of [...input.policy.rules].toSorted((a, b) => compareUtf8(a.id, b.id))) {
    const scopeParts: Array<string> = [rule.scope];
    if (rule.pathGlob !== undefined) scopeParts.push(`path: ${rule.pathGlob}`);
    const flags = rule.flags ?? "";
    policyLinesRaw.push(
      `- \`${rule.id}\` [${scopeParts.join(", ")}]: ${rule.description} (/${rule.pattern}/${flags})`,
    );
  }
  const policyLines = policyLinesRaw.length === 0 ? ["- (none)"] : capListLines(policyLinesRaw);
  sections.push(`### policy_rules\n${policyLines.join("\n")}`);

  if (target.spec != null && target.spec.trim().length > 0) {
    sections.push(`### spec\n${target.spec.trim()}`);
  }

  if ((target.launchCount ?? 0) > 0 && target.notes != null && target.notes.trim().length > 0) {
    sections.push(`### notes (last outcome)\n${target.notes.trim()}`);
  }

  const full = sections.join("\n\n");
  if (full.length <= PLAN_LIMITS.maxPlanBriefChars) return full;

  const suffix = `\n... [truncated to ${PLAN_LIMITS.maxPlanBriefChars} chars]`;
  const budget = PLAN_LIMITS.maxPlanBriefChars - suffix.length;
  return `${truncateCodeUnits(full, budget)}${suffix}`;
};

const REVIEW_EXEMPT_NODE_KINDS: ReadonlySet<PlanNodeKind> = new Set([
  "review",
  "decision",
  "hotfix",
  "milestone",
]);

const awaitsReview = (node: PlanTreeNode): boolean =>
  node.reviewPending === true && node.status !== "done" && !REVIEW_EXEMPT_NODE_KINDS.has(node.kind);

export const renderPlanTree = (input: PlanTreeInput): string => {
  const includeDone = input.includeDone === true;
  const milestoneId = input.nodes.find((node) => node.kind === "milestone")?.nodeId ?? null;
  const hiddenDone = includeDone
    ? 0
    : input.nodes.filter((node) => node.status === "done" && node.kind !== "milestone").length;
  const compacted = input.counts.compacted ?? 0;
  const visibleNodes = includeDone
    ? input.nodes
    : input.nodes.filter((node) => node.status !== "done" && node.kind !== "milestone");
  const pendingReview =
    input.counts.pendingReview ?? input.nodes.filter((node) => awaitsReview(node)).length;

  const nodeById = new Map<string, PlanTreeNode>();
  for (const node of visibleNodes) {
    nodeById.set(node.nodeId, node);
  }

  const readySet = new Set<string>(input.readyNodeIds ?? []);

  const decisionByNode = new Map<string, PlanTreeDecision>();
  for (const decision of input.decisions ?? []) {
    decisionByNode.set(decision.nodeId, decision);
  }

  const openFindingsByNode = new Map<string, number>();
  for (const finding of input.findings ?? []) {
    if (finding.nodeId === null) continue;
    if (finding.status !== "open" && finding.status !== "assigned") continue;
    openFindingsByNode.set(finding.nodeId, (openFindingsByNode.get(finding.nodeId) ?? 0) + 1);
  }

  const parentsByNode = new Map<string, Array<PlanTreeNode>>();
  const dependentsByNode = new Map<string, Array<PlanTreeNode>>();
  const seenEdges = new Set<string>();
  for (const edge of input.edges) {
    const child = nodeById.get(edge.nodeId);
    const parent = nodeById.get(edge.dependsOn);
    if (child === undefined || parent === undefined) continue;
    const key = `${edge.nodeId}\0${edge.dependsOn}`;
    if (seenEdges.has(key)) continue;
    seenEdges.add(key);

    const parents = parentsByNode.get(child.nodeId) ?? [];
    parents.push(parent);
    parentsByNode.set(child.nodeId, parents);

    const deps = dependentsByNode.get(parent.nodeId) ?? [];
    deps.push(child);
    dependentsByNode.set(parent.nodeId, deps);
  }

  for (const list of parentsByNode.values()) list.sort(compareBySortKeyThenId);
  for (const list of dependentsByNode.values()) list.sort(compareBySortKeyThenId);

  const roots: Array<PlanTreeNode> = [];
  const primaryChildren = new Map<string, Array<PlanTreeNode>>();
  const extraParentsByNode = new Map<string, ReadonlyArray<string>>();

  const sortedNodes = [...visibleNodes].toSorted(compareBySortKeyThenId);
  for (const node of sortedNodes) {
    const parents = parentsByNode.get(node.nodeId) ?? [];
    if (parents.length === 0) {
      roots.push(node);
      continue;
    }
    const primary = parents[0]!;
    const children = primaryChildren.get(primary.nodeId) ?? [];
    children.push(node);
    primaryChildren.set(primary.nodeId, children);
    if (parents.length > 1) {
      extraParentsByNode.set(
        node.nodeId,
        parents.slice(1).map((p) => p.nodeId),
      );
    }
  }
  for (const list of primaryChildren.values()) list.sort(compareBySortKeyThenId);

  const formatNodeLabel = (node: PlanTreeNode, includeExtraParents: boolean): string => {
    const statusLabel =
      node.status === "pending" && readySet.has(node.nodeId) && !awaitsReview(node)
        ? "ready"
        : node.status;
    const tags: Array<string> = [];
    if (awaitsReview(node)) tags.push("review");
    const decision = decisionByNode.get(node.nodeId);
    if (decision !== undefined) {
      tags.push(`${decision.decisionId}:${decision.status}`);
    }
    const openFindings = openFindingsByNode.get(node.nodeId) ?? 0;
    if (openFindings > 0) {
      tags.push(`findings:${openFindings}`);
    }
    if (node.status === "running" && node.baseSource === "unknown") {
      tags.push("base:unknown");
    }
    if (includeExtraParents) {
      const extra = extraParentsByNode.get(node.nodeId);
      if (extra !== undefined && extra.length > 0) {
        tags.push(`also:${extra.join(",")}`);
      }
    }
    const hold = input.heldBy?.get(node.nodeId);
    if (hold !== undefined) {
      tags.push(formatHoldWait(hold));
    }
    const tagSuffix = tags.length > 0 ? ` {${tags.join(", ")}}` : "";
    const resourceLabel = node.exclusiveResource ? ` [${node.exclusiveResource}]` : "";
    return `${node.nodeId} (${node.kind}) [${statusLabel}]${resourceLabel} ${node.title}${tagSuffix}`;
  };

  const c = input.counts;
  const revSuffix = input.revision === undefined ? "" : ` rev ${input.revision}`;
  const decisionExtra =
    c.decisionsAwaitingPrerequisites > 0
      ? ` awaitingPrereqs=${c.decisionsAwaitingPrerequisites}`
      : "";
  const completeExtra = c.complete ? " | COMPLETE" : "";

  const headerLines: Array<string> = [
    `Plan: ${input.title} (${input.planId}${revSuffix})`,
    `Fronts: running=${c.running} ready=${c.ready} blocked=${c.blocked} pending=${c.pending} done=${c.done} failed=${c.failed} | pendingDecisions=${c.pendingDecisions}${decisionExtra} | openFindings=${c.openFindings.total} (P0=${c.openFindings.p0}, unassigned=${c.openFindings.unassigned}) | pendingReview=${pendingReview}${completeExtra}`,
  ];
  const compactedLabel = milestoneId === null ? "" : ` into ${milestoneId}`;
  if (hiddenDone > 0 && compacted > 0) {
    headerLines.push(
      `✓ ${hiddenDone} done nodes hidden; ${compacted} compacted${compactedLabel} (includeDone:true lists live done nodes)`,
    );
  } else if (hiddenDone > 0) {
    headerLines.push(`✓ ${hiddenDone} done nodes hidden (includeDone:true lists live done nodes)`);
  } else if (compacted > 0) {
    headerLines.push(`✓ ${compacted} compacted${compactedLabel}`);
  }

  const bodyLines: Array<string> = [];
  const visited = new Set<string>();
  const activeStack = new Set<string>();

  type TreeChild =
    | { readonly kind: "node"; readonly node: PlanTreeNode }
    | { readonly kind: "cycle"; readonly nodeId: string };

  const renderSubtree = (node: PlanTreeNode, prefix: string, isLast: boolean, isRoot: boolean) => {
    const connector = isRoot ? "" : isLast ? "└── " : "├── ";
    bodyLines.push(`${prefix}${connector}${formatNodeLabel(node, true)}`);
    visited.add(node.nodeId);
    activeStack.add(node.nodeId);

    const children: Array<TreeChild> = [];
    const primary = primaryChildren.get(node.nodeId) ?? [];
    const emittedCycleTargets = new Set<string>();

    for (const child of primary) {
      if (activeStack.has(child.nodeId)) {
        if (!emittedCycleTargets.has(child.nodeId)) {
          emittedCycleTargets.add(child.nodeId);
          children.push({ kind: "cycle", nodeId: child.nodeId });
        }
      } else if (!visited.has(child.nodeId)) {
        children.push({ kind: "node", node: child });
      }
    }

    for (const depChild of dependentsByNode.get(node.nodeId) ?? []) {
      if (activeStack.has(depChild.nodeId) && !emittedCycleTargets.has(depChild.nodeId)) {
        emittedCycleTargets.add(depChild.nodeId);
        children.push({ kind: "cycle", nodeId: depChild.nodeId });
      }
    }

    const childPrefix = isRoot ? "" : `${prefix}${isLast ? "    " : "│   "}`;
    for (let i = 0; i < children.length; i++) {
      const item = children[i]!;
      const itemIsLast = i === children.length - 1;
      if (item.kind === "cycle") {
        const leafConnector = itemIsLast ? "└── " : "├── ";
        bodyLines.push(`${childPrefix}${leafConnector}↻ ${item.nodeId} (cycle)`);
      } else {
        renderSubtree(item.node, childPrefix, itemIsLast, false);
      }
    }

    activeStack.delete(node.nodeId);
  };

  for (let i = 0; i < roots.length; i++) {
    renderSubtree(roots[i]!, "", i === roots.length - 1, true);
  }

  const unplaced = sortedNodes.filter((node) => !visited.has(node.nodeId));
  if (unplaced.length > 0) {
    bodyLines.push("Unplaced (in a cycle):");
    for (let i = 0; i < unplaced.length; i++) {
      const node = unplaced[i]!;
      const isLast = i === unplaced.length - 1;
      const connector = isLast ? "└── " : "├── ";
      bodyLines.push(`${connector}${formatNodeLabel(node, false)}`);
      const cycleDeps = (parentsByNode.get(node.nodeId) ?? []).map((p) => p.nodeId);
      const childPrefix = isLast ? "    " : "│   ";
      for (let j = 0; j < cycleDeps.length; j++) {
        const depConnector = j === cycleDeps.length - 1 ? "└── " : "├── ";
        bodyLines.push(`${childPrefix}${depConnector}↻ ${cycleDeps[j]!} (cycle)`);
      }
    }
  }

  if (input.nodes.length === 0) {
    bodyLines.push("(no nodes)");
  }

  const allLines = [...headerLines, ...bodyLines];
  const full = allLines.join("\n");
  if (Buffer.byteLength(full, "utf8") <= PLAN_LIMITS.maxPlanTreeBytes) {
    return full;
  }

  const maxBytes = PLAN_LIMITS.maxPlanTreeBytes;
  const kept: Array<string> = [];
  let usedBytes = 0;

  for (let i = 0; i < allLines.length; i++) {
    const line = allLines[i]!;
    const remainingAfter = allLines.length - i - 1;
    const footer =
      remainingAfter > 0 ? `\n... [truncated: ${remainingAfter} more lines, 8 KB cap]` : "";
    const footerBytes = Buffer.byteLength(footer, "utf8");
    const prefixBytes = kept.length === 0 ? 0 : 1;
    const lineBytes = Buffer.byteLength(line, "utf8");
    if (usedBytes + prefixBytes + lineBytes + footerBytes > maxBytes) {
      const omitted = allLines.length - kept.length;
      const finalFooter = `... [truncated: ${omitted} more lines, 8 KB cap]`;
      const sep = kept.length === 0 ? "" : "\n";
      if (usedBytes + sep.length + Buffer.byteLength(finalFooter, "utf8") <= maxBytes) {
        kept.push(finalFooter);
      }
      break;
    }
    kept.push(line);
    usedBytes += prefixBytes + lineBytes;
  }

  return kept.join("\n");
};

export const renderPlanStatusLine = (planTitle: string, counts: PlanCounts): string => {
  const suffix = `: ${counts.running} running, ${counts.ready} ready, ${counts.blocked} blocked, ${counts.pendingDecisions} pending decisions, ${counts.openFindings.total} open findings.`;
  const prefix = 'Plan "';
  const close = '"';
  const full = `${prefix}${planTitle}${close}${suffix}`;
  if (full.length <= PLAN_STATUS_LINE_MAX_CHARS) return full;
  const ellipsis = "...";
  const maxTitleLen = Math.max(
    1,
    PLAN_STATUS_LINE_MAX_CHARS - prefix.length - close.length - suffix.length - ellipsis.length,
  );
  return `${prefix}${truncateCodeUnits(planTitle, maxTitleLen)}${ellipsis}${close}${suffix}`;
};
