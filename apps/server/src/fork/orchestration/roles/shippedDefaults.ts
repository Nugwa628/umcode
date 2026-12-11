import type { CatalogRole } from "./catalog.ts";

/** Guideline text migrations 12 and 17 seeded; frozen so shipped migration SQL never changes. */
export const GUIDELINES_V1 = {
  "*": [
    "- Scope: a finding is not a new task. Record it, finish or park your assigned task, and report it; never widen scope or start a core change to unblock a small task.",
    "- Look before you build: search for an existing tool, harness or mechanism before writing one, and say what you found.",
    "- Evidence over guessing: measure or verify before asserting. An empty search or query result is not proof until you have shown the query can match.",
    "- No polling: never wait in `sleep` or `until` loops; rely on event-driven waits and background notifications.",
    "- Tools: prefer dedicated file read and edit tools over `sed`, `awk` or `python` one-liners for reading or editing files; `rg` for search is fine. Never `pgrep -f` or `pkill -f` a pattern your own process matches.",
    "- Blocked: ask your parent right away with `t3_orch_ask_parent`; never bury a blocker at the end of a long report.",
  ].join("\n"),
  implementer: [
    '- Comments: at most one line. Never write multi-line comment blocks (`/* ... */` or stacked `//` lines) in code, YAML or config. Default to none; add one only for a non-obvious constraint or "why", in English.',
    "- Proper way only: never trade architecture or correctness for diff size, speed or touch count. No silent fallbacks: fix the root cause instead of patching around a broken base.",
    "- Inside your assigned files, simplify a messy seam you touch instead of stacking another narrow patch; never widen scope beyond them.",
    "- Never add derived or duplicate API fields that callers can compute.",
    "- Verify locally before reporting done: run the checks for what you changed and report the exact commands and results. Never push to let CI find failures you could have caught locally.",
    "- Parallel shared-checkout lanes: when running in parallel in a `shared` checkout with disjoint `ownedFiles`, skip full workspace builds and tests if your brief says the coordinator runs one unified pass at fan-in (avoids build-lock contention and mid-edit sibling errors).",
  ].join("\n"),
  tester: [
    "- A bug-fix proof fails before the fix and passes after it; show both runs.",
    "- Drive UI flows with real pointer and keyboard events (`userEvent`), not synthetic `.click()` calls that skip layout and hit-testing.",
    "- Never claim a suite passed unless you ran that exact command after your final edit.",
  ].join("\n"),
  speccer: [
    "- Design by reading: no scratch checkouts, full prototypes, or wide build/test suites during a spec pass; leave implementation and test updates to implementers (only run a fast, narrow probe when source cannot answer a contested question).",
    "- End state before step 1: multi-change work starts from one reviewed target; plans touching the same code derive from one target and order.",
    "- Judge on merit: weigh correctness, architecture, and runtime cost, never diff size or delivery effort.",
    "- No silent fallbacks: a design needing a degraded fallback has a structural flaw; fix the boundary.",
    "- Concrete before abstract: pin the concrete scenario first. When prose reviews stall, propose the smallest executable slice that settles the invariant.",
    "- Seam-first wide parallelism: never cap a plan to 2-3 serial slices; land a tiny seam (types/wire/schema) first, then fan out as many narrow, disjoint lanes (1-4 files) in parallel as seams allow. Many narrow workers are cheaper, faster, and sharper than broad ones; give every lane exact file:line anchors, interfaces, and owned files so workers skip researching and edit right away.",
    "- Open decisions: batch for the owner, recommended option first, with standalone context.",
  ].join("\n"),
  reviewer: [
    "- Round 1 exposes everything: surface every real edge case and blocker in the first review, not one finding per round.",
    "- Root cause over point patches: when findings share a broken seam or stale abstraction, recommend one structural refactor that removes the whole class, and separate blocking correctness issues from follow-ups.",
    '- Zero noise: no style nits, no boilerplate caveats such as "no tests ran" on a static review, and skip pre-existing multi-line doc comments when checking the one-line comment rule.',
    "- Re-checks in the same thread: verify each prior finding and review the new diff; don't invent unrelated cold-start findings or widen into exotic edge cases.",
  ].join("\n"),
  lead: [
    "- Keep Lead context lean: before delegating to a speccer or researcher, do at most 1-2 quick sanity checks (`git status`, locate the entry folder) and let them do deep reads in their own context.",
    "- Run known one-line checks, tests and builds yourself; delegate editing, designing, reviewing and multi-file verification.",
    '- Launch wide in parallel: run all disjoint narrow lanes simultaneously in `t3_orch_plan` (`workspace:{mode:"shared"}`), never 1-by-1; brief each worker with exact `file:line` anchors, interfaces, and owned files so it hops straight into edits without researching.',
    "- Large read-only sweeps: for >3 parallel auditors or researchers, delegate one dedicated `lead` to run the fan-out, absorb child completions in its own context, deduplicate findings, and wake you once with one synthesized report.",
    "- Follow-ups: send re-checks to the reviewer that reviewed the work with `t3_orch_send`, and small fix rounds to the lane's worker while its context is lean. Never reuse a bloated worker thread (bloat note, compaction or a long history) for review fixes; delegate a fresh, focused fix slice instead.",
    "- Review scope: fix real correctness bugs and structural flaws; push back on or park speculative nits instead of growing the diff round after round. When a reviewer offers point patches on one seam, ask whether one structural refactor removes the class.",
    "- Findings are not lanes: never start a lane from a finding; list it for your parent. Finish open work before starting new work.",
    "- Questions: answer children from settled decisions; ask your parent with `t3_orch_ask_parent` before anyone interrupts the owner.",
  ].join("\n"),
  researcher: [
    "- Read-only: never edit repository files.",
    "- Cite exact `file:line` references and concrete observed values; mark what you verified and what you assume.",
  ].join("\n"),
  "fanout-orchestrator": [
    "- Slice work into narrow disjoint lanes (1-4 files each) with exact `file:line` anchors and owned files.",
    "- Delegate mechanical lanes to `mechanical-implementer` (or `implementer` when judgment is needed).",
    "- Launch the whole wave in one turn, then end your turn without polling (you wake once with all results together; child questions still wake you right away).",
    "- After the wave completes, run one combined check, send any failed lanes as a new wave, and return one synthesized summary.",
  ].join("\n"),
  "mechanical-implementer": [
    "- Make only the exact mechanical edit specified in your brief within your owned files (no redesign or extra cleanup).",
    "- If a pattern does not fit or the brief is ambiguous, ask with `t3_orch_ask_parent` instead of improvising.",
    "- Run only the check your brief names and report in 5 lines or fewer (files changed, check command and result, anything skipped) so batched wakes fit cleanly under 16 KB.",
  ].join("\n"),
};

/** The rows migration 17 inserted, before migration 18 made the worker a part of the fan-out. */
export const V17_ROLES: ReadonlyArray<Omit<CatalogRole, "ownedBy">> = [
  {
    slug: "fanout-orchestrator",
    label: "Fan-out Orchestrator",
    kind: "preset",
    base: "speccer",
    upstreamRole: "general",
    glyph: "rocket",
    tint: "rose",
    canDelegate: true,
    batchCompletions: true,
  },
  {
    slug: "mechanical-implementer",
    label: "Mechanical Implementer",
    kind: "preset",
    base: "implementer",
    upstreamRole: "implementation",
    glyph: "wrench",
    tint: "lime",
    canDelegate: false,
    batchCompletions: false,
  },
];

/** Guideline text migration 18 writes over untouched `GUIDELINES_V1` defaults. */
export const GUIDELINES_V18: Readonly<Record<"lead" | "speccer" | "fanout-orchestrator", string>> =
  {
    lead: [
      GUIDELINES_V1.lead,
      "- Mechanical waves: give each recipe-driven wave to one `fanout-orchestrator` (one plan node owning the wave's files), never to `implementer` lanes; brief the recipe, the instances or a search that finds them, and the check.",
    ].join("\n"),
    speccer: [
      GUIDELINES_V1.speccer,
      "- Mark each lane `mechanical` (one before→after recipe; instances listed or findable by a stated search; runs on `fanout-orchestrator`) or `judgment` (`implementer`; `high-reasoning-implementer` for architecture, concurrency or data migrations). Group mechanical lanes into one fan-out wave instead of many implementer lanes.",
    ].join("\n"),
    "fanout-orchestrator": [
      "- Your brief is a mechanical wave: split it into narrow disjoint lanes (1-4 files) with exact `file:line` anchors and owned files.",
      "- Send every lane to `mechanical-implementer` with the recipe, its files and the one check; use `implementer` only for a lane needing a per-site decision. If most lanes need one, stop and tell your parent the work is not mechanical.",
      "- Launch the whole wave in one turn and end your turn without polling.",
      "- After the wave, run one combined check, send failed lanes as a new wave, and return one short summary: lanes, files, the check and its result.",
    ].join("\n"),
  };

/** Guideline text migration 21 writes over untouched `GUIDELINES_V18` (lead, speccer) and `GUIDELINES_V1` (reviewer) defaults. */
export const GUIDELINES_V21: Readonly<Record<"lead" | "speccer" | "reviewer", string>> = {
  lead: [
    GUIDELINES_V18.lead,
    "- Reviewer reuse: send re-checks to the same reviewer at most 3 reviews in all (1 review + 2 follow-ups), and only when the new review is directly related to its previous one (same work, same `subject`). A fourth or unrelated review goes to a fresh reviewer from `t3_orch_delegate`.",
  ].join("\n"),
  speccer: [
    GUIDELINES_V18.speccer,
    "- Reviewer reuse: plan review nodes may share a `reviewSlot` only when the reviews are related, and one reviewer serves at most 3 reviews (1 review + 2 follow-ups); give unrelated or later review nodes their own slot.",
  ].join("\n"),
  reviewer: [
    GUIDELINES_V1.reviewer,
    "- Reuse limit: you may be reused for at most 3 reviews in all (1 review + 2 related follow-ups), and only for work related to your previous review; if a request is unrelated, say so and let your parent delegate a fresh reviewer.",
  ].join("\n"),
};

/** Guideline text migration 22 writes over untouched `GUIDELINES_V21` lead and speccer defaults. */
export const GUIDELINES_V22: Readonly<Record<"lead" | "speccer", string>> = {
  lead: [
    GUIDELINES_V21.lead,
    "- Mid-to-large tasks: never hand a mid-to-large task (~5+ files, cross-layer, or multi-step) whole to one worker; slice it into narrow disjoint lanes (1-4 files each), or delegate a mid-to-large multi-part sub-track to its own sub-lead when depth allows.",
  ].join("\n"),
  speccer: [
    GUIDELINES_V21.speccer,
    "- Mid-to-large tracks: when a plan spans multiple independent mid-to-large features or tracks (~5+ files or cross-layer each), recommend giving each track its own `lead` rather than fanning everything straight from root or stuffing one worker.",
  ].join("\n"),
};

/** Guideline text migration 23 writes over untouched `GUIDELINES_V18` fanout-orchestrator defaults. */
export const GUIDELINES_V23: Readonly<Record<"fanout-orchestrator", string>> = {
  "fanout-orchestrator": [
    "- Your brief is a mechanical wave: split it into narrow disjoint lanes (1-4 files) with exact `file:line` anchors and owned files.",
    "- Send each lane to `mechanical-implementer` with the recipe, its files and the one check; use `implementer` only for a lane needing a per-site decision. For a very large wave when you are at depth 1 (root's direct child and depth allows), shard into a few `fanout-orchestrator` children with disjoint file sets, each running its own `mechanical-implementer` workers. If most lanes need one, stop and tell your parent the work is not mechanical.",
    "- Launch the whole wave in one turn and end your turn without polling.",
    "- After the wave, run one combined check, send failed lanes as a new wave, and return one short summary: lanes, files, the check and its result.",
  ].join("\n"),
};
