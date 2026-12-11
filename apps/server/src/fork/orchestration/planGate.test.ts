import { describe, expect, it } from "@effect/vitest";

import {
  GATE_DP_BUDGET,
  GATE_ERROR_LIMIT,
  GATE_WARNING_LIMIT,
  canonicalizeNewOwnedPatterns,
  canonicalizeOwnedPatterns,
  compareUtf8,
  computeGateDelta,
  createGateBudget,
  gateDeltaAllowsWrite,
  incompletePrerequisitesForNode,
  isWholeRepoPattern,
  matchesOwnedPattern,
  normalizeRepoPath,
  parseOwnedPattern,
  pathMinLen,
  patternsOverlap,
  readySet,
  segMinLen,
  toGateView,
  validatePlanGate1,
  type GateEdgeInput,
  type GateNodeInput,
} from "./planGate.ts";

const makeNode = (nodeId: string, overrides: Partial<GateNodeInput> = {}): GateNodeInput => ({
  nodeId,
  kind: "lane",
  status: "pending",
  ownedFiles: [],
  interfacesProduced: [],
  interfacesConsumed: [],
  ...overrides,
});

describe("planGate grammar & paths", () => {
  it("accepts valid POSIX patterns, literal brackets/braces, and directory shorthands", () => {
    const bracketed = parseOwnedPattern("app/[id]/page.tsx");
    expect(bracketed.ok).toBe(true);
    if (bracketed.ok) {
      expect(bracketed.pattern.canonical).toBe("app/[id]/page.tsx");
      expect(bracketed.pattern.kind).toBe("file");
      expect(bracketed.pattern.literalPrefix).toEqual(["app", "[id]", "page.tsx"]);
      expect(bracketed.pattern.hasLeadingWildcard).toBe(false);
    }

    const braced = parseOwnedPattern("src/{a,b}/!index.ts");
    expect(braced.ok).toBe(true);

    const dir = parseOwnedPattern("apps/server/");
    expect(dir.ok).toBe(true);
    if (dir.ok) {
      expect(dir.pattern.canonical).toBe("apps/server/**");
      expect(dir.pattern.kind).toBe("directory");
      expect(dir.pattern.segments).toEqual(["apps", "server", "**"]);
      expect(dir.pattern.wildcardCount).toBe(1);
    }

    const sixWildcards = parseOwnedPattern("**/*?*?*");
    expect(sixWildcards.ok).toBe(true);
    if (sixWildcards.ok) {
      expect(sixWildcards.pattern.wildcardCount).toBe(6);
      expect(sixWildcards.pattern.hasLeadingWildcard).toBe(true);
      expect(sixWildcards.pattern.literalPrefix).toEqual([]);
    }

    expect(parseOwnedPattern("a/x *").ok).toBe(true);
    expect(parseOwnedPattern("a/ ?").ok).toBe(true);
    expect(parseOwnedPattern("a/😀.ts").ok).toBe(true);
    expect(parseOwnedPattern("a/...").ok).toBe(true);
    expect(parseOwnedPattern(".gitignore").ok).toBe(true);
    expect(parseOwnedPattern("a".repeat(120)).ok).toBe(true);
    expect(parseOwnedPattern(Array.from({ length: 16 }, () => "a").join("/")).ok).toBe(true);
  });

  it("refuses every forbidden grammar form", () => {
    const invalidPatterns = [
      "",
      ".",
      "..",
      "a/.",
      "a/..",
      "./a",
      "../a",
      "./",
      "../",
      "/",
      "/src/a.ts",
      "a//b",
      "a/b//",
      "a\\b.ts",
      "a/\u0000b",
      "a/\u0001b",
      "a/\tb",
      "a/\nb",
      "a/\u001fb",
      "a/\u007fb",
      "a/b ",
      "a/* ",
      "a/b\u00a0",
      "a/ /b",
      "**x",
      "x**",
      "a**b",
      "***",
      "a/**x/b",
      Array.from({ length: 17 }, () => "a").join("/"),
      "**/*?*?*?",
      "a".repeat(121),
      `a/${"b".repeat(120)}`,
      `**/${"b".repeat(100)}/${"c".repeat(54)}`,
      `**/${"b".repeat(100)}/${"c".repeat(55)}`,
      `${"a".repeat(119)}/`,
      "a/\ud800b",
      "a/\udc00b",
      "a/\udc00\ud800b",
    ];
    for (const pattern of invalidPatterns) {
      expect(parseOwnedPattern(pattern).ok, `expected refusal for ${JSON.stringify(pattern)}`).toBe(
        false,
      );
    }
  });

  it("canonicalizes, deduplicates, and sorts patterns bytewise in UTF-8 order", () => {
    const res = canonicalizeOwnedPatterns([
      "src/b.ts",
      "src/a/",
      "src/a/**",
      "a/\ud800\udc00",
      "a/\ue000",
    ]);
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.patterns).toEqual(["a/\ue000", "a/\ud800\udc00", "src/a/**", "src/b.ts"]);
    }
    expect(compareUtf8("\ue000", "\ud800\udc00")).toBe(-1);
  });

  it("validates concrete repo paths up to 256 units and rejects unsafe paths", () => {
    expect(normalizeRepoPath("app/[id]/page.tsx")).toBe("app/[id]/page.tsx");
    const deepValid = Array.from({ length: 20 }, () => "ab").join("/");
    expect(normalizeRepoPath(deepValid)).toBe(deepValid);
    const exact256 = `${"a".repeat(100)}/${"b".repeat(100)}/${"c".repeat(54)}`;
    expect(exact256.length).toBe(256);
    expect(normalizeRepoPath(exact256)).toBe(exact256);

    expect(normalizeRepoPath(`${exact256}d`)).toBeNull();
    expect(normalizeRepoPath("a".repeat(121))).toBeNull();
    expect(normalizeRepoPath("")).toBeNull();
    expect(normalizeRepoPath("/a")).toBeNull();
    expect(normalizeRepoPath("a/")).toBeNull();
    expect(normalizeRepoPath("a//b")).toBeNull();
    expect(normalizeRepoPath("a/./b")).toBeNull();
    expect(normalizeRepoPath("a/../b")).toBeNull();
    expect(normalizeRepoPath("a\\b")).toBeNull();
    expect(normalizeRepoPath("a/b ")).toBeNull();
    expect(normalizeRepoPath("a/b\u00a0")).toBeNull();
    expect(normalizeRepoPath("a/\u001fb")).toBeNull();
    expect(normalizeRepoPath("a/\ud800")).toBeNull();
  });
});

describe("planGate membership & exact min-witness-length DP", () => {
  it("matches paths strictly case-sensitively with literal brackets and globstar", () => {
    expect(matchesOwnedPattern("README.md", "README.md")).toBe(true);
    expect(matchesOwnedPattern("README.md", "readme.md")).toBe(false);
    expect(matchesOwnedPattern("app/[id]/page.tsx", "app/[id]/page.tsx")).toBe(true);
    expect(matchesOwnedPattern("app/[id]/page.tsx", "app/i/page.tsx")).toBe(false);
    expect(matchesOwnedPattern("src/{a,b}.ts", "src/{a,b}.ts")).toBe(true);
    expect(matchesOwnedPattern("src/{a,b}.ts", "src/a.ts")).toBe(false);
    expect(matchesOwnedPattern("foo/bar/", "foo/bar")).toBe(true);
    expect(matchesOwnedPattern("foo/bar/", "foo/bar/baz.ts")).toBe(true);
    expect(matchesOwnedPattern("foo/bar/", "foo/barbaz")).toBe(false);
    expect(matchesOwnedPattern("a/**/b", "a/b")).toBe(true);
    expect(matchesOwnedPattern("a/**/b", "a/x/y/b")).toBe(true);
    expect(matchesOwnedPattern("a/?", "a/😀")).toBe(true);
    expect(matchesOwnedPattern("a/?", "a/.")).toBe(false);
    expect(matchesOwnedPattern("a/??", "a/..")).toBe(false);
    expect(matchesOwnedPattern("a/x *", "a/x ")).toBe(false);
    expect(matchesOwnedPattern("a/x *", "a/x a")).toBe(true);
  });

  it("computes exact overlap matrix, dot/whitespace guards, and Unicode case sensitivity", () => {
    expect(patternsOverlap("a/**/b", "a/b")).toBe(true);
    expect(patternsOverlap("a/*/c", "a/b/*")).toBe(true);
    expect(patternsOverlap("src/*.ts", "*.ts")).toBe(false);
    expect(patternsOverlap("foo/bar", "foo/bar/")).toBe(true);
    expect(pathMinLen(["foo", "bar"], ["foo", "bar", "**"])).toBe(7);

    expect(patternsOverlap("a/.?", "a/?.")).toBe(false);
    expect(segMinLen(".?", "?.")).toBe(Infinity);
    expect(patternsOverlap("a/x *", "a/??")).toBe(false);
    expect(segMinLen("x *", "??")).toBe(Infinity);
    expect(patternsOverlap("a/x *", "a/???")).toBe(true);
    expect(segMinLen("x *", "???")).toBe(3);
    expect(patternsOverlap("a/ ?", "a/??")).toBe(true);
    expect(segMinLen(" ?", "??")).toBe(2);

    expect(patternsOverlap("README.md", "readme.md")).toBe(false);
    expect(patternsOverlap("a/ς", "a/σ")).toBe(false);
    expect(patternsOverlap("a/ß", "a/SS")).toBe(false);
    expect(segMinLen("?", "😀")).toBe(2);
  });

  it("enforces the exact 120-unit segment boundary in segMinLen", () => {
    const a60 = `${"a".repeat(60)}*`;
    const a61 = `${"a".repeat(61)}*`;
    const b60 = `*${"b".repeat(60)}`;
    const a119 = `${"a".repeat(119)}*`;
    const b119 = `*${"b".repeat(119)}`;

    expect(parseOwnedPattern(a60).ok).toBe(true);
    expect(parseOwnedPattern(a61).ok).toBe(true);
    expect(parseOwnedPattern(b60).ok).toBe(true);
    expect(parseOwnedPattern(a119).ok).toBe(true);
    expect(parseOwnedPattern(b119).ok).toBe(true);

    expect(segMinLen(a60, b60)).toBe(120);
    expect(patternsOverlap(a60, b60)).toBe(true);
    expect(segMinLen(a61, b60)).toBe(Infinity);
    expect(patternsOverlap(a61, b60)).toBe(false);
    expect(segMinLen(a119, b119)).toBe(Infinity);
    expect(patternsOverlap(a119, b119)).toBe(false);
  });

  it("enforces the exact 256/257-unit full-path boundary in direct pathMinLen DP tests", () => {
    const p = ["a".repeat(100), "**"];
    const q256 = ["**", "b".repeat(100), "c".repeat(54)];
    const q257 = ["**", "b".repeat(100), "c".repeat(55)];

    expect(pathMinLen(p, q256)).toBe(256);
    expect(pathMinLen(p, q257)).toBe(Infinity);
    expect(pathMinLen(["**"], ["**"])).toBe(1);
    expect(pathMinLen(["**", "a"], ["**", "a"])).toBe(1);
  });
});

describe("planGate Gate-1 validator", () => {
  it("detects concurrent file collisions only when nodes are unordered and caps patterns at 3", () => {
    const nodes: GateNodeInput[] = [
      makeNode("a", { ownedFiles: ["src/1.ts", "src/2.ts", "src/3.ts", "src/4.ts"] }),
      makeNode("b", { ownedFiles: ["src/1.ts", "src/2.ts", "src/3.ts", "src/4.ts"] }),
      makeNode("c", { ownedFiles: ["src/1.ts"], dependsOn: ["a"] }),
    ];
    const res = validatePlanGate1(nodes);
    expect(res.valid).toBe(false);
    const collisions = res.errors.filter((e) => e.code === "file_collision");
    expect(collisions.map((c) => c.key)).toEqual(["file_collision|a|b", "file_collision|b|c"]);
    expect(collisions[0]!.patterns).toEqual([
      [0, 0],
      [1, 1],
      [2, 2],
    ]);
    expect(collisions.some((c) => c.key === "file_collision|a|c")).toBe(false);
  });

  it("skips file_collision when either node in an unordered pair is done while keeping non-done collisions", () => {
    const doneVsActive = validatePlanGate1([
      makeNode("a-done", { status: "done", ownedFiles: ["src/shared.ts"] }),
      makeNode("b-pending", { status: "pending", ownedFiles: ["src/shared.ts"] }),
      makeNode("c-done", { status: "done", ownedFiles: ["src/shared.ts"] }),
    ]);
    expect(doneVsActive.valid).toBe(true);
    expect(doneVsActive.errors.filter((e) => e.code === "file_collision")).toEqual([]);

    const doneVsRunning = validatePlanGate1([
      makeNode("a-done", { status: "done", ownedFiles: ["src/shared.ts"] }),
      makeNode("b-running", { status: "running", ownedFiles: ["src/shared.ts"] }),
    ]);
    expect(doneVsRunning.valid).toBe(true);

    const activePairs = validatePlanGate1([
      makeNode("n-pending", { status: "pending", ownedFiles: ["src/shared.ts"] }),
      makeNode("n-running", { status: "running", ownedFiles: ["src/shared.ts"] }),
      makeNode("n-blocked", { status: "blocked", ownedFiles: ["src/shared.ts"] }),
      makeNode("n-failed", { status: "failed", ownedFiles: ["src/shared.ts"] }),
      makeNode("n-done", { status: "done", ownedFiles: ["src/shared.ts"] }),
    ]);
    const keys = activePairs.errors.filter((e) => e.code === "file_collision").map((e) => e.key);
    expect(keys).toEqual([
      "file_collision|n-blocked|n-failed",
      "file_collision|n-blocked|n-pending",
      "file_collision|n-blocked|n-running",
      "file_collision|n-failed|n-pending",
      "file_collision|n-failed|n-running",
      "file_collision|n-pending|n-running",
    ]);
  });

  it("handles interface rules and producer-pair monotonicity (3->2 repairs, 2->3 regresses)", () => {
    const threeProducers: GateNodeInput[] = [
      makeNode("p1", { interfacesProduced: ["Auth"] }),
      makeNode("p2", { interfacesProduced: ["Auth"] }),
      makeNode("p3", { interfacesProduced: ["Auth"] }),
      makeNode("c1", { interfacesConsumed: ["Auth", "Missing"], dependsOn: ["p1", "p2", "p3"] }),
    ];
    const twoProducers: GateNodeInput[] = [
      makeNode("p1", { interfacesProduced: ["Auth"] }),
      makeNode("p2", { interfacesProduced: ["Auth"] }),
      makeNode("p3", { interfacesProduced: [] }),
      makeNode("c1", { interfacesConsumed: ["Auth", "Missing"], dependsOn: ["p1", "p2", "p3"] }),
    ];

    const g3 = validatePlanGate1(threeProducers);
    const g2 = validatePlanGate1(twoProducers);

    expect(
      g3.errors.filter((e) => e.code === "interface_multiple_producers").map((e) => e.key),
    ).toEqual([
      "interface_multiple_producers|Auth|p1|p2",
      "interface_multiple_producers|Auth|p1|p3",
      "interface_multiple_producers|Auth|p2|p3",
    ]);
    expect(g3.errorKeys.has("interface_no_producer|Missing|c1")).toBe(true);

    expect(gateDeltaAllowsWrite(g3, g2)).toBe(true);
    expect(gateDeltaAllowsWrite(g2, g3)).toBe(false);
    const deltaRegress = computeGateDelta(g2, g3);
    expect(deltaRegress.addedKeys).toEqual([
      "interface_multiple_producers|Auth|p1|p3",
      "interface_multiple_producers|Auth|p2|p3",
    ]);

    const notDownstream = validatePlanGate1([
      makeNode("p1", { interfacesProduced: ["Api"] }),
      makeNode("c1", { interfacesConsumed: ["Api"] }),
    ]);
    expect(notDownstream.errorKeys.has("interface_consumer_not_downstream|Api|c1|p1")).toBe(true);

    const transitiveOk = validatePlanGate1([
      makeNode("p1", { interfacesProduced: ["Api"] }),
      makeNode("mid", { dependsOn: ["p1"] }),
      makeNode("c1", { interfacesConsumed: ["Api"], dependsOn: ["mid"] }),
    ]);
    expect(transitiveOk.valid).toBe(true);
  });

  it("reports only cyclic SCC edges, self-loops, unreachable downstream nodes, and missing deps", () => {
    const nodes: GateNodeInput[] = [
      makeNode("upstream"),
      makeNode("cyc-a", { dependsOn: ["cyc-b", "upstream"] }),
      makeNode("cyc-b", { dependsOn: ["cyc-a"] }),
      makeNode("down-1", { dependsOn: ["cyc-a"] }),
      makeNode("down-2", { dependsOn: ["down-1"] }),
      makeNode("self", { dependsOn: ["self"] }),
      makeNode("ghost-dep", { dependsOn: ["does-not-exist"] }),
    ];
    const res = validatePlanGate1(nodes);
    expect(res.valid).toBe(false);
    expect(res.errors.filter((e) => e.code === "cycle").map((e) => e.key)).toEqual([
      "cycle|cyc-a|cyc-b",
      "cycle|cyc-b|cyc-a",
      "cycle|self|self",
    ]);
    expect(res.errors.filter((e) => e.code === "unreachable").map((e) => e.key)).toEqual([
      "unreachable|down-1",
      "unreachable|down-2",
    ]);
    expect(res.errors.filter((e) => e.code === "missing_dependency").map((e) => e.key)).toEqual([
      "missing_dependency|ghost-dep|does-not-exist",
    ]);
    expect(res.errorKeys.has("unreachable|upstream")).toBe(false);

    const bigCycle: GateNodeInput[] = Array.from({ length: 10 }, (_, i) =>
      makeNode(`c${String(i).padStart(2, "0")}`, {
        dependsOn: [`c${String((i + 1) % 10).padStart(2, "0")}`],
      }),
    );
    const bigRes = validatePlanGate1(bigCycle);
    const firstCycleErr = bigRes.errors.find((e) => e.code === "cycle")!;
    expect(firstCycleErr.nodeIds).toEqual(["c00", "c01", "c02", "c03", "c04", "c05", "c06", "c07"]);
  });

  it("reports kind ownership errors and warnings", () => {
    const nodes: GateNodeInput[] = [
      makeNode("rev", { kind: "review", ownedFiles: ["src/a.ts"] }),
      makeNode("dec", { kind: "decision", ownedFiles: ["src/b.ts"] }),
      makeNode("prod", { interfacesProduced: ["UnusedIface"] }),
    ];
    const res = validatePlanGate1(nodes);
    expect(res.errorKeys.has("kind_owns_files|rev")).toBe(true);
    expect(res.errorKeys.has("kind_owns_files|dec")).toBe(true);
    expect(res.warningKeys.has("review_without_target|rev")).toBe(true);
    expect(res.warningKeys.has("decision_gates_nothing|dec")).toBe(true);
    expect(res.warningKeys.has("isolated|rev")).toBe(true);
    expect(res.warningKeys.has("interface_unused|UnusedIface")).toBe(true);
  });

  it("enforces default 40-error / 20-warning caps, uncapped delta keys, and byte-stable output", () => {
    const nodes: GateNodeInput[] = [];
    for (let i = 0; i < 25; i++) {
      const id = `n${String(i).padStart(2, "0")}`;
      nodes.push(
        makeNode(id, {
          ownedFiles: ["shared.ts"],
          interfacesProduced: [`Unused${String(i).padStart(2, "0")}`],
        }),
      );
    }
    const forward = validatePlanGate1(nodes);
    const reversed = validatePlanGate1([...nodes].toReversed());

    expect(forward.totalErrors).toBe((25 * 24) / 2);
    expect(forward.errors).toHaveLength(GATE_ERROR_LIMIT);
    expect(forward.warnings).toHaveLength(GATE_WARNING_LIMIT);
    expect(forward.truncated).toBe(true);
    expect(forward.errorKeys.size).toBe(forward.totalErrors);
    expect(JSON.stringify(toGateView(forward))).toBe(JSON.stringify(toGateView(reversed)));

    const custom100 = validatePlanGate1(nodes, [], [], { maxErrors: 100 });
    expect(custom100.errors).toHaveLength(100);
    expect(custom100.truncated).toBe(true);

    const withOneMore = validatePlanGate1([
      ...nodes,
      makeNode("z99", { ownedFiles: ["shared.ts"] }),
    ]);
    const delta = computeGateDelta(forward, withOneMore);
    expect(delta.allowed).toBe(false);
    expect(delta.totalAdded).toBe(25);
    expect(delta.addedKeys).toHaveLength(20);
  });
});

describe("planGate budget, performance, and readySet", () => {
  it("completes or exhausts budget deterministically on adversarial 16 leading wildcards vs 144 literals", () => {
    const nodes: GateNodeInput[] = [];
    for (let i = 0; i < 16; i++) {
      const tag = String(i).padStart(2, "0");
      nodes.push(
        makeNode(`w${tag}`, {
          ownedFiles: [`**/*?${tag}*?*`],
        }),
      );
    }
    for (let i = 0; i < 144; i++) {
      const tag = String(i).padStart(3, "0");
      nodes.push(
        makeNode(`l${tag}`, {
          ownedFiles: [`dir${tag}/sub/${"x".repeat(40)}-${tag}.ts`],
        }),
      );
    }
    const res = validatePlanGate1(nodes);
    const repeat = validatePlanGate1([...nodes].toReversed());
    expect(res.cellsUsed).toBeGreaterThan(0);
    expect(res.cellsUsed).toBe(repeat.cellsUsed);
    if (res.budgetExceeded) {
      expect(res.errorKeys.has("gate_budget_exceeded")).toBe(true);
      expect(res.valid).toBe(false);
    } else {
      expect(res.cellsUsed).toBeLessThanOrEqual(GATE_DP_BUDGET);
    }
  });

  it("refuses any write whose post-state exceeds budget even when pre-state also exceeded it", () => {
    const beforeNodes: GateNodeInput[] = [
      makeNode("a", { ownedFiles: ["**/*?*?*"] }),
      makeNode("b", { ownedFiles: ["src/alpha/beta/gamma.ts"] }),
    ];
    const afterNodes: GateNodeInput[] = [
      makeNode("a", { ownedFiles: ["**/*?*?*"] }),
      makeNode("b", { ownedFiles: ["src/alpha/beta/delta.ts"] }),
    ];
    const before = validatePlanGate1(beforeNodes, [], [], { budget: 10 });
    const after = validatePlanGate1(afterNodes, [], [], { budget: 10 });

    expect(before.budgetExceeded).toBe(true);
    expect(after.budgetExceeded).toBe(true);
    expect(gateDeltaAllowsWrite(before, after)).toBe(false);
    expect(computeGateDelta(before, after).budgetExceeded).toBe(true);
  });

  it("keeps a 160-pattern wildcard-free plan within <= 3,676,080 cells and realistic 100-node plan < 10%", () => {
    const wildcardFreeNodes: GateNodeInput[] = [];
    for (let i = 0; i < 160; i++) {
      const id = `n${String(i).padStart(3, "0")}`;
      const segs = Array.from({ length: 15 }, (_, k) => `s${k}`).join("/");
      wildcardFreeNodes.push(makeNode(id, { ownedFiles: [`${segs}/${id}`] }));
    }
    const wfResult = validatePlanGate1(wildcardFreeNodes);
    expect(wfResult.valid).toBe(true);
    expect(wfResult.budgetExceeded).toBe(false);
    expect(wfResult.cellsUsed).toBeLessThanOrEqual(3_676_080);

    const realisticNodes: GateNodeInput[] = [];
    for (let i = 0; i < 100; i++) {
      const id = `lane-${String(i).padStart(3, "0")}`;
      realisticNodes.push(
        makeNode(id, {
          ownedFiles: [`packages/mod-${i}/*.ts`],
        }),
      );
    }
    const realisticResult = validatePlanGate1(realisticNodes);
    expect(realisticResult.valid).toBe(true);
    expect(realisticResult.cellsUsed).toBeLessThan(GATE_DP_BUDGET * 0.1);
  });

  it("computes readySet using memoized pair overlaps with 0 new DP cells and fails closed on missing pair", () => {
    const nodes: GateNodeInput[] = [
      makeNode("base", { status: "done", ownedFiles: ["src/base.ts"], sortKey: 1 }),
      makeNode("run", {
        status: "running",
        ownedFiles: ["src/run.ts"],
        dependsOn: ["base"],
        sortKey: 2,
      }),
      makeNode("next-b", {
        status: "pending",
        ownedFiles: ["src/b.ts"],
        dependsOn: ["base"],
        sortKey: 3,
      }),
      makeNode("next-a", {
        status: "pending",
        ownedFiles: ["src/a.ts"],
        dependsOn: ["base"],
        sortKey: 3,
      }),
      makeNode("dec", {
        kind: "decision",
        status: "pending",
        dependsOn: ["base"],
        sortKey: 0,
      }),
      makeNode("exhausted", {
        status: "pending",
        ownedFiles: ["src/e.ts"],
        dependsOn: ["base"],
        launchCount: 20,
        sortKey: 0,
      }),
    ];
    const edges: GateEdgeInput[] = [];
    const gate = validatePlanGate1(nodes, edges);
    expect(gate.valid).toBe(true);

    const ready = readySet(nodes, edges, gate);
    expect(ready.dpCellsUsed).toBe(0);
    expect(ready.withheld).toEqual([]);
    expect(ready.ready).toEqual(["next-a", "next-b"]);

    const corruptedGate = {
      ...gate,
      pairOverlaps: new Map([...gate.pairOverlaps].filter(([key]) => key !== "next-a\0run")),
    };
    const closed = readySet(nodes, edges, corruptedGate);
    expect(closed.dpCellsUsed).toBe(0);
    expect(closed.ready).toEqual(["next-b"]);
    expect(closed.withheld).toEqual([{ nodeId: "next-a", runningNodeId: "run", reason: "files" }]);
  });

  it("withholds a pending node whose exclusiveResource is held by a running node", () => {
    const nodes: GateNodeInput[] = [
      makeNode("p4", { status: "running", exclusiveResource: "gpu", sortKey: 1 }),
      makeNode("p5", { exclusiveResource: "gpu", sortKey: 2 }),
      makeNode("p6", { sortKey: 3 }),
    ];
    const result = readySet(nodes, [], validatePlanGate1(nodes, []));
    expect(result.ready).toEqual(["p6"]);
    expect(result.withheld).toEqual([
      { nodeId: "p5", runningNodeId: "p4", reason: "resource", key: "gpu" },
    ]);
  });

  it("withholds a pending review whose reviewSlot is held by a running review", () => {
    const nodes: GateNodeInput[] = [
      makeNode("r1", { kind: "review", status: "running", reviewSlot: "main", sortKey: 1 }),
      makeNode("r2", { kind: "review", reviewSlot: "main", sortKey: 2 }),
      makeNode("r3", { kind: "review", reviewSlot: "other", sortKey: 3 }),
    ];
    const result = readySet(nodes, [], validatePlanGate1(nodes, []));
    expect(result.ready).toEqual(["r3"]);
    expect(result.withheld).toEqual([
      { nodeId: "r2", runningNodeId: "r1", reason: "slot", key: "main" },
    ]);
  });

  it("keeps nodes with different exclusiveResource tokens ready together", () => {
    const nodes: GateNodeInput[] = [
      makeNode("a", { exclusiveResource: "gpu", sortKey: 1 }),
      makeNode("b", { exclusiveResource: "db", sortKey: 2 }),
    ];
    const result = readySet(nodes, [], validatePlanGate1(nodes, []));
    expect(result.ready).toEqual(["a", "b"]);
    expect(result.withheld).toEqual([]);
  });

  it("releases a resource-held node once the holder is done", () => {
    const nodes: GateNodeInput[] = [
      makeNode("p4", { status: "done", exclusiveResource: "gpu", sortKey: 1 }),
      makeNode("p5", { exclusiveResource: "gpu", sortKey: 2 }),
    ];
    const result = readySet(nodes, [], validatePlanGate1(nodes, []));
    expect(result.ready).toEqual(["p5"]);
    expect(result.withheld).toEqual([]);
  });

  it("gates downstream nodes on transitive prerequisites behind resolved decision nodes", () => {
    const runningGraph: GateNodeInput[] = [
      makeNode("sl-perf", { status: "running", ownedFiles: ["src/perf.ts"], sortKey: 1 }),
      makeNode("d1", {
        kind: "decision",
        status: "done",
        dependsOn: ["sl-perf"],
        sortKey: 2,
      }),
      makeNode("d2", {
        kind: "decision",
        status: "done",
        dependsOn: ["d1"],
        sortKey: 3,
      }),
      makeNode("release", {
        status: "pending",
        ownedFiles: ["src/release.ts"],
        dependsOn: ["d2"],
        sortKey: 4,
      }),
    ];
    const gateWhileRunning = validatePlanGate1(runningGraph, []);
    expect(gateWhileRunning.valid).toBe(true);
    expect(incompletePrerequisitesForNode(runningGraph, [], "release")).toEqual(["sl-perf"]);
    expect(readySet(runningGraph, [], gateWhileRunning).ready).toEqual([]);

    const doneGraph = runningGraph.map((node) =>
      node.nodeId === "sl-perf" ? { ...node, status: "done" as const } : node,
    );
    const gateWhenDone = validatePlanGate1(doneGraph, []);
    expect(incompletePrerequisitesForNode(doneGraph, [], "release")).toEqual([]);
    expect(readySet(doneGraph, [], gateWhenDone).ready).toEqual(["release"]);

    const cyclicDecisions: GateNodeInput[] = [
      makeNode("c1", { kind: "decision", status: "done", dependsOn: ["c2"] }),
      makeNode("c2", { kind: "decision", status: "done", dependsOn: ["c1"] }),
      makeNode("after-cycle", { status: "pending", dependsOn: ["c1"] }),
    ];
    expect(incompletePrerequisitesForNode(cyclicDecisions, [], "after-cycle")).toEqual([]);
  });

  it("tracks standalone segMinLen budget exhaustion cleanly", () => {
    const tiny = createGateBudget(5);
    expect(segMinLen("a*b", "a*b", tiny)).toBe(Infinity);
    expect(tiny.exceeded).toBe(true);
  });
});

describe("planGate literal-prefix prefilter", () => {
  it("records every leading wildcard-free segment", () => {
    const prefixOf = (raw: string) => {
      const parsed = parseOwnedPattern(raw);
      if (!parsed.ok) throw new Error(parsed.reason);
      return parsed.pattern.literalPrefix;
    };
    expect(prefixOf("crates/sunrise-sim/src/**")).toEqual(["crates", "sunrise-sim", "src"]);
    expect(prefixOf("crates/*/src/a.rs")).toEqual(["crates"]);
    expect(prefixOf("crates/sunrise-sim/")).toEqual(["crates", "sunrise-sim"]);
    expect(prefixOf("**/Cargo.toml")).toEqual([]);
    expect(prefixOf("Cargo.toml")).toEqual(["Cargo.toml"]);
  });

  it("separates patterns that share only a first segment without running the DP", () => {
    const budget = createGateBudget();
    expect(patternsOverlap("crates/a/src/lib.rs", "crates/b/src/lib.rs", budget)).toBe(false);
    expect(budget.used).toBe(0);
    expect(patternsOverlap("crates/a/**", "crates/*/src/lib.rs", budget)).toBe(true);
    expect(patternsOverlap("crates/a/src/lib.rs", "crates/a/src/lib.rs/**", budget)).toBe(true);
    expect(patternsOverlap("crates/a/**", "crates/a", budget)).toBe(true);
  });

  it("keeps a 100-node Rust-shaped plan with 320+ patterns inside GATE_DP_BUDGET", () => {
    const crate = "crates/sunrise-sim";
    const nodes: GateNodeInput[] = [];
    let patterns = 0;
    for (let i = 0; i < 100; i++) {
      const ownedFiles = [
        `${crate}/src/engine/world/m${i}/**`,
        `${crate}/src/engine/world/m${i}.rs`,
        `${crate}/tests/engine/m${i}/**`,
        `${crate}/benches/engine/m${i}/**`,
        `${crate}/docs/engine/m${i}.md`,
      ];
      patterns += ownedFiles.length;
      nodes.push(makeNode(`lane-${String(i).padStart(3, "0")}`, { ownedFiles }));
    }
    expect(patterns).toBeGreaterThanOrEqual(320);

    const res = validatePlanGate1(nodes);
    expect(res.valid).toBe(true);
    expect(res.budgetExceeded).toBe(false);
    expect(res.cellsUsed).toBe(0);

    const withCrateGlobs = validatePlanGate1(
      nodes.map((node, i) => ({
        ...node,
        ownedFiles: [`crates/*/src/g${i}/**`, ...node.ownedFiles.slice(1)],
      })),
    );
    expect(withCrateGlobs.valid).toBe(true);
    expect(withCrateGlobs.budgetExceeded).toBe(false);
    expect(withCrateGlobs.cellsUsed).toBeLessThan(GATE_DP_BUDGET * 0.1);
  });
});

describe("planGate whole-repo pattern rejection on new writes", () => {
  it("rejects wildcard-only patterns and accepts anchored ones", () => {
    for (const raw of ["**", "*", "*/**", "**/*", "**/**", "*/*", "**/*/**"]) {
      const res = canonicalizeNewOwnedPatterns(["src/a.ts", raw]);
      expect(res.ok, raw).toBe(false);
      if (!res.ok) expect(res.index).toBe(1);
    }
    for (const raw of ["**/Cargo.toml", "crates/*/src/a.rs", "**/*.rs", "src/**", "??/**"]) {
      expect(canonicalizeNewOwnedPatterns([raw]).ok, raw).toBe(true);
    }
  });

  it("leaves parsing, matching and legacy canonicalization of broad patterns untouched", () => {
    const parsed = parseOwnedPattern("**");
    expect(parsed.ok).toBe(true);
    if (parsed.ok) expect(isWholeRepoPattern(parsed.pattern)).toBe(true);
    expect(matchesOwnedPattern("**", "any/where/file.ts")).toBe(true);
    expect(canonicalizeOwnedPatterns(["**", "*/**"]).ok).toBe(true);
    expect(validatePlanGate1([makeNode("legacy", { ownedFiles: ["**"] })]).valid).toBe(true);
  });
});

describe("planGate overlap property", () => {
  it("agrees with exhaustive witness search over a bounded path universe", () => {
    const vocab = ["a", "b", "aa", "ab", "ba", "bb"];
    const paths: string[] = [];
    let layer: string[] = [""];
    for (let depth = 1; depth <= 4; depth++) {
      layer = layer.flatMap((prefix) =>
        vocab.map((seg) => (prefix === "" ? seg : `${prefix}/${seg}`)),
      );
      paths.push(...layer);
    }
    const forms = ["a", "b", "ab", "?", "*", "**", "a*", "*b", "a?", "?b"];

    let seed = 0x2545f491;
    const next = (bound: number) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed % bound;
    };
    const patterns = new Set<string>();
    while (patterns.size < 250) {
      const len = 1 + next(3);
      patterns.add(Array.from({ length: len }, () => forms[next(forms.length)]!).join("/"));
    }

    const words = Math.ceil(paths.length / 32);
    const matched = [...patterns].map((pattern) => {
      const bits = new Uint32Array(words);
      for (let i = 0; i < paths.length; i++) {
        if (matchesOwnedPattern(pattern, paths[i]!)) bits[i >> 5]! |= 1 << (i & 31);
      }
      return { pattern, bits };
    });

    let overlapping = 0;
    for (let i = 0; i < matched.length; i++) {
      for (let j = i; j < matched.length; j++) {
        const a = matched[i]!;
        const b = matched[j]!;
        let witness = false;
        for (let w = 0; w < words && !witness; w++) witness = (a.bits[w]! & b.bits[w]!) !== 0;
        const gate = patternsOverlap(a.pattern, b.pattern);
        expect(gate, `${a.pattern} vs ${b.pattern}`).toBe(witness);
        if (witness) overlapping++;
      }
    }
    expect(overlapping).toBeGreaterThan(1000);
  });
});

describe("planGate ambient overlaps", () => {
  const lanes = (a: ReadonlyArray<string>, b: ReadonlyArray<string>) => [
    makeNode("a", { ownedFiles: a }),
    makeNode("b", { ownedFiles: b }),
  ];
  const collisions = (res: ReturnType<typeof validatePlanGate1>) =>
    res.errors.filter((e) => e.code === "file_collision");

  it("allows independent lanes that share a path covered by ambientFiles", () => {
    const nodes = lanes(["src/a/**", "Cargo.lock"], ["src/b/**", "Cargo.lock"]);
    expect(collisions(validatePlanGate1(nodes))).toHaveLength(1);
    const res = validatePlanGate1(nodes, [], [], { ambientFiles: ["Cargo.lock"] });
    expect(collisions(res)).toHaveLength(0);
    expect(res.valid).toBe(true);
    expect(res.pairOverlaps.get("a\0b")).toBe(false);
  });

  it("allows overlaps under an ambient directory but still flags uncovered overlaps", () => {
    const covered = lanes(["docs/a/*.md"], ["docs/**"]);
    expect(
      collisions(validatePlanGate1(covered, [], [], { ambientFiles: ["docs/**"] })),
    ).toHaveLength(0);

    const uncovered = lanes(["src/**"], ["src/x.ts"]);
    expect(
      collisions(validatePlanGate1(uncovered, [], [], { ambientFiles: ["docs/**", "Cargo.lock"] })),
    ).toHaveLength(1);

    const broader = lanes(["**"], ["src/x.ts"]);
    expect(
      collisions(validatePlanGate1(broader, [], [], { ambientFiles: ["src/x.ts"] })),
    ).toHaveLength(0);
    const wider = lanes(["src/**"], ["src/**"]);
    expect(
      collisions(validatePlanGate1(wider, [], [], { ambientFiles: ["src/x.ts"] })),
    ).toHaveLength(1);
  });
});

describe("planGate landed interfaces", () => {
  it("lets a landed interface satisfy consumers without a live producer", () => {
    const nodes = [makeNode("c", { interfacesConsumed: ["Landed"] }), makeNode("other")];
    const bare = validatePlanGate1(nodes);
    expect(bare.errorKeys.has("interface_no_producer|Landed|c")).toBe(true);

    for (const landedInterfaces of [["Landed"], new Set(["Landed"])]) {
      const res = validatePlanGate1(nodes, [], [], { landedInterfaces });
      expect(res.valid).toBe(true);
      expect([...res.errorKeys]).toEqual([]);
    }
  });

  it("never counts landed producers toward multiple-producer or downstream checks", () => {
    const nodes = [
      makeNode("p", { interfacesProduced: ["Api"] }),
      makeNode("c", { interfacesConsumed: ["Api"] }),
    ];
    const edges: GateEdgeInput[] = [{ nodeId: "c", dependsOn: "p" }];
    const res = validatePlanGate1(nodes, edges, [], { landedInterfaces: ["Api"] });
    expect(res.valid).toBe(true);
    expect([...res.errorKeys].some((k) => k.startsWith("interface_multiple_producers"))).toBe(
      false,
    );

    const unordered = validatePlanGate1(nodes, [], [], { landedInterfaces: ["Api"] });
    expect([...unordered.errorKeys]).toEqual(["interface_consumer_not_downstream|Api|c|p"]);

    const landedOnly = validatePlanGate1(
      [
        makeNode("c1", { interfacesConsumed: ["Api"] }),
        makeNode("c2", { interfacesConsumed: ["Api"] }),
      ],
      [],
      [],
      { landedInterfaces: ["Api"] },
    );
    expect(landedOnly.valid).toBe(true);
    expect(landedOnly.warningKeys.has("interface_unused|Api")).toBe(false);
  });

  it("rejects a live producer of an interface a compacted node already produced", () => {
    const res = validatePlanGate1([makeNode("p2", { interfacesProduced: ["X"] })], [], [], {
      landedProducers: new Map([["X", ["p1"]]]),
    });
    expect(res.valid).toBe(false);
    expect([...res.errorKeys]).toEqual(["interface_multiple_producers|X|p1|p2"]);
    const issue = res.errors.find((e) => e.code === "interface_multiple_producers");
    expect(issue?.nodeIds).toEqual(["p1", "p2"]);
    expect(issue?.interface).toBe("X");
  });

  it("lets live consumers use a compacted producer's interface", () => {
    const res = validatePlanGate1([makeNode("c1", { interfacesConsumed: ["X"] })], [], [], {
      landedProducers: new Map([["X", ["p1"]]]),
    });
    expect(res.valid).toBe(true);
    expect([...res.errorKeys]).toEqual([]);
  });
});

describe("planGate hotfix and milestone kinds", () => {
  it("checks hotfix file overlaps like lanes and accepts them once ordered", () => {
    const nodes = [
      makeNode("hot", { kind: "hotfix", ownedFiles: ["src/a.ts"] }),
      makeNode("lane", { ownedFiles: ["src/**"] }),
    ];
    const unordered = validatePlanGate1(nodes);
    expect([...unordered.errorKeys]).toEqual(["file_collision|hot|lane"]);
    expect(unordered.pairOverlaps.get("hot\0lane")).toBe(true);

    const ordered = validatePlanGate1(nodes, [{ nodeId: "lane", dependsOn: "hot" }]);
    expect(ordered.valid).toBe(true);
  });

  it("skips isolated warnings for hotfix and milestone and forbids milestone files", () => {
    const res = validatePlanGate1([
      makeNode("lane"),
      makeNode("hot", { kind: "hotfix" }),
      makeNode("ms", { kind: "milestone", status: "done" }),
    ]);
    expect([...res.warningKeys]).toEqual(["isolated|lane"]);
    expect(res.valid).toBe(true);

    const owning = validatePlanGate1([
      makeNode("ms", { kind: "milestone", status: "done", ownedFiles: ["src/a.ts"] }),
    ]);
    expect([...owning.errorKeys]).toEqual(["kind_owns_files|ms"]);
  });
});
