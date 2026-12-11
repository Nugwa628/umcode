import { describe, expect, it } from "@effect/vitest";

import {
  BRIEF_LIST_MAX_LINES,
  PLAN_STATUS_LINE_MAX_CHARS,
  renderPlanBrief,
  renderPlanStatusLine,
  renderPlanTree,
  type PlanBriefInput,
  type PlanBriefNode,
  type PlanTreeInput,
} from "./planBrief.ts";
import { PLAN_LIMITS, type PlanCounts } from "./planWire.ts";

const makeCounts = (overrides: Partial<PlanCounts> = {}): PlanCounts => ({
  running: 1,
  ready: 2,
  blocked: 1,
  pending: 3,
  done: 2,
  failed: 0,
  pendingDecisions: 1,
  decisionsAwaitingPrerequisites: 0,
  openFindings: { total: 3, p0: 1, unassigned: 1 },
  complete: false,
  ...overrides,
});

const makeNode = (nodeId: string, overrides: Partial<PlanBriefNode> = {}): PlanBriefNode => ({
  nodeId,
  title: `Title ${nodeId}`,
  kind: "lane",
  status: "pending",
  ownedFiles: [],
  produces: [],
  consumes: [],
  ...overrides,
});

describe("renderPlanBrief", () => {
  it("renders deterministic scope block with owned_files, interfaces, findings, do-not-touch, and policy", () => {
    const shaA = "a".repeat(40);
    const shaB = "b".repeat(40);
    const baseInput: PlanBriefInput = {
      planId: "plan_alpha",
      planTitle: "Phase 6 Plan",
      nodeId: "lane-b",
      nodes: [
        makeNode("seam-a", {
          kind: "seam",
          status: "done",
          ownedFiles: ["src/contracts.ts"],
          produces: ["WireSchema"],
          artifactPath: "docs/wire.md",
          verifiedHeadSha: shaA,
        }),
        makeNode("lane-b", {
          title: "Implement Verifier",
          status: "running",
          ownedFiles: ["src/verify.ts", "src/brief.ts"],
          produces: ["VerifyEngine"],
          consumes: ["WireSchema"],
          baseCommitSha: shaB,
          baseSource: "manual",
          spec: "Keep git runner raw-byte safe.",
          notes: "Previous attempt timed out on symlink test.",
          launchCount: 1,
        }),
        makeNode("lane-c", {
          status: "pending",
          ownedFiles: ["src/store.ts", "src/http.ts"],
        }),
        makeNode("lane-done", {
          status: "done",
          ownedFiles: ["src/finished.ts"],
        }),
      ],
      edges: [{ nodeId: "lane-b", dependsOn: "seam-a" }],
      findings: [
        {
          findingId: "F2",
          severity: "P1",
          summary: "Check symlink escape",
          nodeId: "lane-b",
          status: "assigned",
        },
        {
          findingId: "F1",
          severity: "P0",
          summary: "Enforce 400-file cap early",
          nodeId: "lane-b",
          status: "open",
        },
        {
          findingId: "F3",
          severity: "P0",
          summary: "Already closed finding",
          nodeId: "lane-b",
          status: "verified_closed",
        },
        {
          findingId: "F4",
          severity: "P0",
          summary: "Other node finding",
          nodeId: "lane-c",
          status: "assigned",
        },
      ],
      policy: {
        builtins: ["no_multiline_comments"],
        rules: [
          {
            id: "no-todo",
            description: "Disallow TODO markers",
            pattern: "TODO",
            scope: "added_lines",
            pathGlob: "src/**",
          },
        ],
      },
    };

    const rendered = renderPlanBrief(baseInput);
    expect(rendered).toContain("## Plan Scope: lane-b (Implement Verifier)");
    expect(rendered).toContain("base bbbbbbbbbbbb (manual)");
    expect(rendered).toContain("### owned_files\n- `src/brief.ts`\n- `src/verify.ts`");
    expect(rendered).toContain("### interfaces_produced\n- `VerifyEngine`");
    expect(rendered).toContain(
      "### interfaces_consumed\n- `WireSchema`: producer: seam-a (done), artifact: `docs/wire.md`, commit: aaaaaaaaaaaa",
    );
    expect(rendered).toContain(
      "### findings\n- [F1] (P0) Enforce 400-file cap early\n- [F2] (P1) Check symlink escape",
    );
    expect(rendered).not.toContain("F3");
    expect(rendered).not.toContain("F4");
    expect(rendered).toContain(
      "### do-not-touch\n- `src/http.ts` (owned by lane-c)\n- `src/store.ts` (owned by lane-c)",
    );
    expect(rendered).not.toContain("src/contracts.ts");
    expect(rendered).not.toContain("src/finished.ts");
    expect(rendered).toContain("- builtin `no_multiline_comments`");
    expect(rendered).toContain(
      "- `no-todo` [added_lines, path: src/**]: Disallow TODO markers (/TODO/)",
    );
    expect(rendered).toContain("### spec\nKeep git runner raw-byte safe.");
    expect(rendered).toContain(
      "### notes (last outcome)\nPrevious attempt timed out on symlink test.",
    );

    const shuffled = renderPlanBrief({
      ...baseInput,
      nodes: [...baseInput.nodes].toReversed(),
      findings: [...baseInput.findings].toReversed(),
    });
    expect(shuffled).toBe(rendered);
  });

  it("renders base pending, base unknown, and base prepared header variants", () => {
    const pending = renderPlanBrief({
      planId: "plan_1",
      planTitle: "P",
      nodeId: "n1",
      nodes: [makeNode("n1", { baseCommitSha: null, baseSource: null })],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
    });
    expect(pending).toContain("base pending");

    const unknown = renderPlanBrief({
      planId: "plan_1",
      planTitle: "P",
      nodeId: "n1",
      nodes: [makeNode("n1", { baseCommitSha: null, baseSource: "unknown" })],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
    });
    expect(unknown).toContain("base unknown (supply baseRef)");

    const prepared = renderPlanBrief({
      planId: "plan_1",
      planTitle: "P",
      nodeId: "n1",
      nodes: [
        makeNode("n1", {
          baseCommitSha: "1234567890abcdef".padEnd(40, "0"),
          baseSource: "prepared",
        }),
      ],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
    });
    expect(prepared).toContain("base 1234567890ab (prepared)");
  });

  it("caps each list at 40 lines and total output at 8000 characters", () => {
    const manyOwned = Array.from(
      { length: 50 },
      (_, i) => `src/file-${String(i).padStart(2, "0")}.ts`,
    );
    const listCapped = renderPlanBrief({
      planId: "plan_cap",
      planTitle: "Cap Test",
      nodeId: "n1",
      nodes: [makeNode("n1", { ownedFiles: manyOwned })],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
    });
    const ownedBlock = listCapped.split("### owned_files\n")[1]!.split("\n\n")[0]!;
    expect(ownedBlock.split("\n")).toHaveLength(BRIEF_LIST_MAX_LINES);
    expect(ownedBlock).toContain("(+11 more)");

    const longFindings = Array.from({ length: 40 }, (_, i) => ({
      findingId: `F${i + 1}`,
      severity: "P1" as const,
      summary: "x".repeat(120),
      nodeId: "n1",
      status: "assigned" as const,
    }));
    const otherNodes = Array.from({ length: 30 }, (_, i) =>
      makeNode(`other-${i}`, {
        status: "running",
        ownedFiles: [`src/very-long-module-name-${i}/${"k".repeat(80)}.ts`],
      }),
    );
    const truncated = renderPlanBrief({
      planId: "plan_huge",
      planTitle: "Huge Brief",
      nodeId: "n1",
      nodes: [
        makeNode("n1", {
          ownedFiles: Array.from({ length: 32 }, (_, i) => `src/owned-${i}/${"a".repeat(90)}.ts`),
          notes: "N".repeat(1000),
        }),
        ...otherNodes,
      ],
      edges: [],
      findings: longFindings,
      policy: { rules: [], builtins: [] },
    });
    expect(truncated.length).toBeLessThanOrEqual(PLAN_LIMITS.maxPlanBriefChars);
    expect(truncated).toContain("[truncated to 8000 chars]");
  });

  it("renders ### spec whenever non-empty and ### notes (last outcome) only when launchCount > 0", () => {
    const briefOf = (overrides: Partial<PlanBriefNode>) =>
      renderPlanBrief({
        planId: "plan_spec",
        planTitle: "Spec vs Notes",
        nodeId: "lane-a",
        nodes: [makeNode("lane-a", overrides)],
        edges: [],
        findings: [],
        policy: { rules: [], builtins: [] },
      });

    const unlaunched = briefOf({
      spec: "  Implement v16 migration  ",
      notes: "Stale pre-launch note",
      launchCount: 0,
    });
    expect(unlaunched).toContain("### spec\nImplement v16 migration");
    expect(unlaunched).not.toContain("### notes (last outcome)");
    expect(unlaunched).not.toContain("Stale pre-launch note");

    const omittedLaunchCount = briefOf({
      spec: "Spec only",
      notes: "Should not render",
    });
    expect(omittedLaunchCount).toContain("### spec\nSpec only");
    expect(omittedLaunchCount).not.toContain("### notes (last outcome)");

    const launched = briefOf({
      spec: "Implement v16 migration",
      notes: "  First attempt failed lint  ",
      launchCount: 1,
    });
    expect(launched).toContain("### spec\nImplement v16 migration");
    expect(launched).toContain("### notes (last outcome)\nFirst attempt failed lint");
    expect(launched.indexOf("### spec")).toBeLessThan(launched.indexOf("### notes (last outcome)"));

    const blanks = briefOf({
      spec: "   ",
      notes: "   ",
      launchCount: 2,
    });
    expect(blanks).not.toContain("### spec");
    expect(blanks).not.toContain("### notes (last outcome)");
  });
});

describe("renderPlanBrief hotfix and compacted producers", () => {
  const brief = (overrides: Partial<PlanBriefInput> & { readonly kind?: "hotfix" | "lane" }) =>
    renderPlanBrief({
      planId: "plan_alpha",
      planTitle: "Plan",
      nodeId: "target",
      nodes: [
        makeNode("target", {
          kind: overrides.kind ?? "lane",
          ownedFiles: ["src/t.ts"],
          consumes: ["Wire"],
        }),
      ],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
      ...(overrides.compactedProducers === undefined
        ? {}
        : { compactedProducers: overrides.compactedProducers }),
    });

  it("adds the hotfix guidance line only for hotfix nodes", () => {
    const line =
      "Hotfix: an urgent fix outside the reviewed plan; keep the change minimal and inside owned_files.";
    expect(brief({ kind: "hotfix" })).toContain(line);
    expect(brief({ kind: "lane" })).not.toContain("Hotfix:");
  });

  it("lists landed compacted producers for consumed interfaces without live producers", () => {
    const rendered = brief({
      compactedProducers: [
        {
          nodeId: "old-seam",
          title: "Old seam",
          produces: ["Wire", "Other"],
          notes: "Landed in abc123.",
        },
        { nodeId: "old-b", title: "Old B", produces: ["Wire"], notes: null },
      ],
    });
    expect(rendered).toContain(
      "- `Wire`: producer: old-b (Old B, landed, compacted); producer: old-seam (Old seam, landed, compacted, notes: Landed in abc123.)",
    );
    expect(rendered).not.toContain("producer: (none)");
    expect(brief({})).toContain("- `Wire`: producer: (none)");
  });
});

describe("renderPlanBrief exclusive resource", () => {
  const line =
    "Exclusive resource: gpu. No other node of this plan runs while you hold it; release it by finishing.";
  const briefOf = (overrides: Partial<PlanBriefNode>) =>
    renderPlanBrief({
      planId: "plan_alpha",
      planTitle: "Plan",
      nodeId: "p4",
      nodes: [makeNode("p4", { status: "running", ...overrides })],
      edges: [],
      findings: [],
      policy: { rules: [], builtins: [] },
    });

  it("states the exclusive resource right after the scope header", () => {
    const brief = briefOf({ exclusiveResource: "gpu" });
    expect(brief).toContain(line);
    expect(brief.indexOf("## Plan Scope")).toBeLessThan(brief.indexOf(line));
    expect(brief.indexOf(line)).toBeLessThan(brief.indexOf("### owned_files"));
  });

  it("omits the line when the node holds no resource", () => {
    expect(briefOf({})).not.toContain("Exclusive resource");
    expect(briefOf({ exclusiveResource: null })).not.toContain("Exclusive resource");
  });
});

describe("renderPlanTree and renderPlanStatusLine", () => {
  it("renders smallest-sort_key tree with exact open-front counts and secondary parents", () => {
    const input: PlanTreeInput = {
      planId: "plan_tree",
      title: "Rollout",
      revision: 4,
      nodes: [
        { nodeId: "seam-1", title: "Contracts", kind: "seam", status: "done", sortKey: 1 },
        {
          nodeId: "lane-a",
          title: "Alpha",
          kind: "lane",
          status: "running",
          sortKey: 2,
          baseSource: "unknown",
        },
        { nodeId: "lane-b", title: "Beta", kind: "lane", status: "pending", sortKey: 3 },
        { nodeId: "build-1", title: "Verify", kind: "build", status: "pending", sortKey: 4 },
        { nodeId: "dec-1", title: "Approve", kind: "decision", status: "pending", sortKey: 5 },
      ],
      edges: [
        { nodeId: "lane-a", dependsOn: "seam-1" },
        { nodeId: "lane-b", dependsOn: "seam-1" },
        { nodeId: "build-1", dependsOn: "lane-a" },
        { nodeId: "build-1", dependsOn: "lane-b" },
        { nodeId: "dec-1", dependsOn: "build-1" },
      ],
      counts: makeCounts(),
      readyNodeIds: ["lane-b"],
      decisions: [{ decisionId: "D1", nodeId: "dec-1", status: "pending" }],
      findings: [
        { findingId: "F1", severity: "P0", summary: "Bug", nodeId: "lane-a", status: "assigned" },
      ],
    };

    const tree = renderPlanTree({ ...input, includeDone: true });
    expect(tree).toContain("Plan: Rollout (plan_tree rev 4)");
    expect(tree).toContain(
      "Fronts: running=1 ready=2 blocked=1 pending=3 done=2 failed=0 | pendingDecisions=1 | openFindings=3 (P0=1, unassigned=1) | pendingReview=0",
    );
    expect(tree).toContain("seam-1 (seam) [done] Contracts");
    expect(tree).toContain("├── lane-a (lane) [running] Alpha {findings:1, base:unknown}");
    expect(tree).toContain("│   └── build-1 (build) [pending] Verify {also:lane-b}");
    expect(tree).toContain("│       └── dec-1 (decision) [pending] Approve {D1:pending}");
    expect(tree).toContain("└── lane-b (lane) [ready] Beta");
  });

  it("shows the exclusive resource on node lines and what a held node waits on", () => {
    const tree = renderPlanTree({
      planId: "plan_res",
      title: "Resources",
      nodes: [
        {
          nodeId: "p4",
          title: "Capture",
          kind: "lane",
          status: "running",
          sortKey: 1,
          exclusiveResource: "gpu",
        },
        {
          nodeId: "p5",
          title: "Render",
          kind: "lane",
          status: "pending",
          sortKey: 2,
          exclusiveResource: "gpu",
        },
        { nodeId: "p6", title: "Review", kind: "review", status: "pending", sortKey: 3 },
        { nodeId: "p7", title: "Edit", kind: "lane", status: "pending", sortKey: 4 },
        { nodeId: "p8", title: "Plain", kind: "lane", status: "pending", sortKey: 5 },
      ],
      edges: [],
      counts: makeCounts(),
      heldBy: new Map([
        ["p5", { heldBy: "p4", reason: "resource", key: "gpu" }],
        ["p6", { heldBy: "p9", reason: "slot", key: "final" }],
        ["p7", { heldBy: "p4", reason: "files" }],
      ]),
    });

    expect(tree).toContain("p4 (lane) [running] [gpu] Capture");
    expect(tree).toContain("p5 (lane) [pending] [gpu] Render {waits on resource gpu (held by p4)}");
    expect(tree).toContain("p6 (review) [pending] Review {waits on slot final (held by p9)}");
    expect(tree).toContain("p7 (lane) [pending] Edit {waits on files (held by p4)}");
    expect(tree).toContain("p8 (lane) [pending] Plain");
    expect(tree).not.toContain("p8 (lane) [pending] Plain {");
    expect(tree).not.toContain("p4 (lane) [running] [gpu] Capture {");
  });

  it("renders cycle leaves and Unplaced (in a cycle) group cleanly", () => {
    const tree = renderPlanTree({
      planId: "plan_cyc",
      title: "Cycle Plan",
      nodes: [
        { nodeId: "root", title: "Root", kind: "seam", status: "done", sortKey: 1 },
        { nodeId: "a", title: "Node A", kind: "lane", status: "pending", sortKey: 2 },
        { nodeId: "b", title: "Node B", kind: "lane", status: "pending", sortKey: 3 },
        { nodeId: "x", title: "Pure Cycle X", kind: "lane", status: "pending", sortKey: 10 },
        { nodeId: "y", title: "Pure Cycle Y", kind: "lane", status: "pending", sortKey: 11 },
      ],
      edges: [
        { nodeId: "a", dependsOn: "root" },
        { nodeId: "a", dependsOn: "b" },
        { nodeId: "b", dependsOn: "a" },
        { nodeId: "x", dependsOn: "y" },
        { nodeId: "y", dependsOn: "x" },
      ],
      counts: makeCounts({ running: 0, ready: 0, blocked: 0, pending: 4, done: 1 }),
    });

    expect(tree).toContain("↻ a (cycle)");
    expect(tree).toContain("Unplaced (in a cycle):");
    expect(tree).toContain("x (lane) [pending] Pure Cycle X");
    expect(tree).toContain("y (lane) [pending] Pure Cycle Y");
    expect(tree).toContain("↻ y (cycle)");
    expect(tree).toContain("↻ x (cycle)");
  });

  it("enforces the 8 KB UTF-8 byte cap on renderPlanTree even with multibyte titles", () => {
    const nodes = Array.from({ length: 100 }, (_, i) => ({
      nodeId: `node-${String(i).padStart(3, "0")}`,
      title: "🚀".repeat(30),
      kind: "lane" as const,
      status: "pending" as const,
      sortKey: i,
    }));
    const tree = renderPlanTree({
      planId: "plan_big",
      title: "Big Tree",
      nodes,
      edges: [],
      counts: makeCounts({ pending: 100 }),
    });
    expect(Buffer.byteLength(tree, "utf8")).toBeLessThanOrEqual(PLAN_LIMITS.maxPlanTreeBytes);
    expect(tree).toContain("8 KB cap");
    expect(tree).toContain("Fronts:");
  });

  it("names the producer commit from the strongest available evidence", () => {
    const sha = (char: string) => char.repeat(40);
    const brief = (producer: Partial<PlanBriefNode>) =>
      renderPlanBrief({
        planId: "plan_alpha",
        planTitle: "Plan",
        nodeId: "consumer",
        nodes: [
          makeNode("producer", {
            kind: "seam",
            status: "done",
            ownedFiles: ["src/p.ts"],
            produces: ["Wire"],
            ...producer,
          }),
          makeNode("consumer", { consumes: ["Wire"] }),
        ],
        edges: [{ nodeId: "consumer", dependsOn: "producer" }],
        findings: [],
        policy: { rules: [], builtins: [] },
      });
    const all = {
      verifiedCommitSha: sha("1"),
      verifiedHeadSha: sha("2"),
      attestedSha: sha("3"),
      baseCommitSha: sha("4"),
    };
    expect(brief(all)).toContain("commit: 111111111111");
    expect(brief({ ...all, verifiedCommitSha: null })).toContain("commit: 222222222222");
    expect(brief({ ...all, verifiedCommitSha: null, verifiedHeadSha: null })).toContain(
      "commit: 333333333333",
    );
    expect(
      brief({ ...all, verifiedCommitSha: null, verifiedHeadSha: null, attestedSha: null }),
    ).toContain("commit: 444444444444");
    expect(brief({})).toContain("commit: pending");
  });

  it("renders the shared workspace rules and labels shared producer evidence", () => {
    const sha = (char: string) => char.repeat(40);
    const brief = (producer: Partial<PlanBriefNode>, workspace?: PlanBriefInput["workspace"]) =>
      renderPlanBrief({
        planId: "plan_alpha",
        planTitle: "Plan",
        nodeId: "consumer",
        nodes: [
          makeNode("producer", {
            kind: "seam",
            status: "done",
            ownedFiles: ["src/p.ts"],
            produces: ["Wire"],
            ...producer,
          }),
          makeNode("consumer", { consumes: ["Wire"], ownedFiles: ["src/c.ts"] }),
        ],
        edges: [{ nodeId: "consumer", dependsOn: "producer" }],
        findings: [],
        policy: { rules: [], builtins: [] },
        ...(workspace === undefined ? {} : { workspace }),
      });
    const shared = brief({ verifiedHeadSha: sha("2") }, { path: "/work/lane", branch: "feat/x" });
    expect(shared).toContain("### shared_workspace");
    expect(shared).toContain("`/work/lane` (branch `feat/x`)");
    expect(shared).toContain("Other lanes edit sibling files concurrently");
    expect(shared).toContain("Do not run `git commit`");
    expect(shared).toContain("The coordinator commits at wave barriers.");
    expect(shared).toContain("commit: uncommitted in shared workspace");
    expect(shared.indexOf("### shared_workspace")).toBeLessThan(shared.indexOf("### owned_files"));

    expect(
      brief({ verifiedHeadSha: sha("2"), attestedSha: sha("3") }, { path: "/work/lane" }),
    ).toContain("commit: 333333333333");
    expect(brief({}, { path: "/work/lane" })).toContain("commit: pending");
    expect(brief({ verifiedHeadSha: sha("2") })).not.toContain("shared_workspace");
    expect(brief({ verifiedHeadSha: sha("2") })).toContain("commit: 222222222222");
  });

  const doneTreeNodes: PlanTreeInput["nodes"] = [
    { nodeId: "seam-1", title: "Contracts", kind: "seam", status: "done", sortKey: 1 },
    { nodeId: "ms-1", title: "Milestone", kind: "milestone", status: "done", sortKey: 2 },
    { nodeId: "lane-a", title: "Alpha", kind: "lane", status: "running", sortKey: 3 },
    { nodeId: "lane-b", title: "Beta", kind: "lane", status: "pending", sortKey: 4 },
  ];
  const doneTreeEdges: PlanTreeInput["edges"] = [
    { nodeId: "lane-a", dependsOn: "seam-1" },
    { nodeId: "lane-b", dependsOn: "seam-1" },
    { nodeId: "lane-b", dependsOn: "ms-1" },
  ];

  it("hides done and milestone nodes by default and promotes their children to roots", () => {
    const tree = renderPlanTree({
      planId: "plan_done",
      title: "Done",
      nodes: doneTreeNodes,
      edges: doneTreeEdges,
      counts: makeCounts({ done: 1, compacted: 5 }),
    });
    expect(tree).not.toContain("seam-1");
    expect(tree).not.toContain("(milestone)");
    expect(tree).toContain("\nlane-a (lane) [running] Alpha");
    expect(tree).toContain("\nlane-b (lane) [pending] Beta");
    expect(tree).not.toContain("├──");
    expect(tree).not.toContain("└──");
    const lines = tree.split("\n");
    expect(lines[2]).toBe(
      "✓ 1 done nodes hidden; 5 compacted into ms-1 (includeDone:true lists live done nodes)",
    );
  });

  it("renders only the rollup variants that apply", () => {
    expect(
      renderPlanTree({
        planId: "plan_done",
        title: "Done",
        nodes: doneTreeNodes,
        edges: doneTreeEdges,
        counts: makeCounts(),
      }).split("\n")[2],
    ).toBe("✓ 1 done nodes hidden (includeDone:true lists live done nodes)");
    expect(
      renderPlanTree({
        planId: "plan_done",
        title: "Done",
        nodes: [
          { nodeId: "ms-1", title: "Milestone", kind: "milestone", status: "done", sortKey: 1 },
          { nodeId: "lane-a", title: "Alpha", kind: "lane", status: "pending", sortKey: 2 },
        ],
        edges: [],
        counts: makeCounts({ compacted: 7 }),
      }).split("\n")[2],
    ).toBe("✓ 7 compacted into ms-1");
  });

  it("includeDone lists live done nodes and still notes compacted nodes", () => {
    const tree = renderPlanTree({
      planId: "plan_done",
      title: "Done",
      nodes: doneTreeNodes,
      edges: doneTreeEdges,
      counts: makeCounts({ compacted: 5 }),
      includeDone: true,
    });
    expect(tree).toContain("seam-1 (seam) [done] Contracts");
    expect(tree).toContain("(milestone) [done] Milestone");
    expect(tree).toContain("✓ 5 compacted into ms-1");
    expect(tree).not.toContain("done nodes hidden");
  });

  it("keeps all active nodes untruncated at scale when done nodes collapse", () => {
    const doneNodes = Array.from({ length: 200 }, (_, i) => ({
      nodeId: `done-${String(i).padStart(3, "0")}`,
      title: `Finished work item number ${i}`,
      kind: "lane" as const,
      status: "done" as const,
      sortKey: i,
    }));
    const activeNodes = Array.from({ length: 20 }, (_, i) => ({
      nodeId: `act-${String(i).padStart(2, "0")}`,
      title: `Active work item ${i}`,
      kind: "lane" as const,
      status: "pending" as const,
      sortKey: 1000 + i,
    }));
    const input: PlanTreeInput = {
      planId: "plan_scale",
      title: "Scale",
      nodes: [...doneNodes, ...activeNodes],
      edges: activeNodes.map((n) => ({ nodeId: n.nodeId, dependsOn: "done-000" })),
      counts: makeCounts({ done: 200, pending: 20, compacted: 780 }),
    };
    const tree = renderPlanTree(input);
    expect(Buffer.byteLength(tree, "utf8")).toBeLessThan(PLAN_LIMITS.maxPlanTreeBytes / 2);
    expect(tree).not.toContain("truncated");
    for (const node of activeNodes) expect(tree).toContain(`${node.nodeId} (lane)`);
    expect(tree).not.toContain("done-");
    expect(tree).toContain("✓ 200 done nodes hidden; 780 compacted (includeDone");

    const expanded = renderPlanTree({ ...input, includeDone: true });
    expect(expanded).toContain("done-000 (lane) [done]");
    expect(expanded).toContain("8 KB cap");
  });

  it("shows pendingReview in the header and {review} only on pending-review nodes", () => {
    const tree = renderPlanTree({
      planId: "plan_review",
      title: "Review",
      nodes: [
        {
          nodeId: "n1",
          title: "Needs",
          kind: "lane",
          status: "pending",
          sortKey: 1,
          reviewPending: true,
        },
        {
          nodeId: "n2",
          title: "Approved",
          kind: "lane",
          status: "pending",
          sortKey: 2,
          reviewPending: false,
        },
        {
          nodeId: "n3",
          title: "Urgent",
          kind: "hotfix",
          status: "pending",
          sortKey: 3,
          reviewPending: true,
        },
        {
          nodeId: "n4",
          title: "Landed",
          kind: "lane",
          status: "done",
          sortKey: 4,
          reviewPending: true,
        },
      ],
      edges: [],
      counts: makeCounts(),
      readyNodeIds: ["n1", "n2", "n3"],
    });
    expect(tree).toContain("| pendingReview=1");
    expect(tree).toContain("n1 (lane) [pending] Needs {review}");
    expect(tree).toContain("n2 (lane) [ready] Approved");
    expect(tree).not.toContain("Approved {");
    expect(tree).toContain("n3 (hotfix) [ready] Urgent");
    expect(tree).not.toContain("Urgent {");

    const fromCounts = renderPlanTree({
      planId: "plan_review",
      title: "Review",
      nodes: [],
      edges: [],
      counts: makeCounts({ pendingReview: 4 }),
    });
    expect(fromCounts).toContain("| pendingReview=4");
  });

  it("caps renderPlanStatusLine at 220 characters", () => {
    const shortLine = renderPlanStatusLine("Phase 6", makeCounts());
    expect(shortLine.length).toBeLessThanOrEqual(PLAN_STATUS_LINE_MAX_CHARS);
    expect(shortLine).toContain("1 running");
    expect(shortLine).toContain("2 ready");
    expect(shortLine).toContain("1 pending decisions");
    expect(shortLine).toContain("3 open findings");

    const longLine = renderPlanStatusLine("A".repeat(250), makeCounts());
    expect(longLine.length).toBeLessThanOrEqual(PLAN_STATUS_LINE_MAX_CHARS);
    expect(longLine).toContain("...");
  });
});
