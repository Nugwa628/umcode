# Plan scale

Plans stay usable at hundreds of nodes through two rules: finished work is compacted without being erased, and review cost follows the size of an edit, not the size of the plan. Both are easy to break by "simplifying".

## Compaction is logical, never a `DELETE`

`plan_compact` folds `done` nodes into a `milestone` node by setting `compacted_into` on them. It never deletes rows, because the append-only SQLite triggers (`T-N6` running or done nodes, `T-S1` stamps, `T-F7` findings, `T-E3` edges on running or done nodes, `T-N10` nodes referenced by findings) are the audit history, and a physical delete would have to disable them.

Everything that reads a plan goes through `loadSnapshotSql` in [`planStore.ts`](../../apps/server/src/fork/orchestration/planStore.ts), which:

- projects only live nodes (`compacted_into IS NULL`);
- maps edges whose end is compacted onto the milestone, so dependencies of live nodes still resolve;
- keeps `landedInterfaces` of compacted nodes, so Gate-1 and briefs still see the contracts those nodes delivered.

A new reader that selects from the nodes table directly sees compacted rows and double-counts the budget. Add it to the snapshot instead. The milestone itself is exempt from compaction (`kind <> 'milestone'`).

## Review is a delta, not a plan-wide reset

`review_pending` is stored per node. `structural_revision` bumps only when the edit's `reviewDelta` (see [`planShape.ts`](../../apps/server/src/fork/orchestration/planShape.ts)) is non-empty, and only the nodes in it become pending. Approved nodes stay launchable while a sibling waits for review.

Three things are exempt, so urgent or bookkeeping work never blocks the plan:

- Node kinds `review`, `decision`, `hotfix` and `milestone` never enter a delta. `hotfix` exists so a live fix on an approved plan needs no review round; it is not a shortcut for ordinary lanes.
- Conservative edits, such as adding a dependency (which can only delay a node), leave the delta empty.
- Status, notes, findings and decisions move `revision`, not `structural_revision`, as in [18_plan-shared-workspace.md](18_plan-shared-workspace.md#plan-review-pins-structural-revision).

Approval still pins `structural_revision` plus `review_generation`, so a stale click fails. When changing what counts as structural, change `reviewDelta` and keep the instruction text in `fork/orchestration/instructions.ts` and the `evals/mcp-tool-use` plan cases in step.

Compaction itself lives in [`planCompact.ts`](../../apps/server/src/fork/orchestration/planCompact.ts).
