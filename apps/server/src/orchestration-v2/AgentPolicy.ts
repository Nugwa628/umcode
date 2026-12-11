import type { ThreadId } from "@t3tools/contracts";
import type { AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { WORKFLOW_SCRIPT_TOOL } from "../fork/workflows/wire.ts";

export type { AgentPolicy } from "@t3tools/provider-core/server/agentPolicy";

export class AgentPolicyService extends Context.Service<
  AgentPolicyService,
  { readonly forThread: (threadId: ThreadId) => AgentPolicy | null }
>()("t3/orchestration-v2/AgentPolicy/AgentPolicyService") {}

export const layer = Layer.succeed(AgentPolicyService, { forThread: () => null });

/** Resolves at layer build; a missing service or a thread outside a tree gives null. */
export const resolver = Effect.gen(function* () {
  const service = yield* Effect.serviceOption(AgentPolicyService);
  return (threadId: ThreadId): AgentPolicy | null =>
    Option.isSome(service) ? service.value.forThread(threadId) : null;
});

type Tier = "all" | "delegators" | "belowRoot" | "askUser" | "root" | "never";

const tiers = (tier: Tier, names: string): ReadonlyArray<readonly [string, Tier]> =>
  names
    .split(/\s+/)
    .filter(Boolean)
    .map((name) => [name, tier] as const);

export const TOOL_TIERS: Readonly<Record<string, Tier>> = Object.fromEntries([
  ...tiers(
    "all",
    `t3_todos t3_thread_read t3_submit_output t3_background_wait send_to_user t3_feedback
    tool_search tool_call
    preview_open preview_snapshot preview_navigate preview_act preview_dialog preview_evaluate
    preview_recording_start preview_recording_stop preview_resize preview_set_appearance
    preview_status preview_wait_for t3_preview_list t3_preview_close html_preview html_render
    device_list device_open device_close device_screenshot
    pull_request_create pull_request_list pull_request_merge pull_request_read pull_request_respond
    pull_request_review pull_request_update ci_logs ci_rerun link_pull_request link_pull_requests
    unlink_pull_request unlink_pull_requests list_thread_pull_requests watch_pull_request
    unwatch_pull_request read_pull_request_guide write_pull_request_guides
    list_issues read_issue create_issue comment_on_issue set_issue_state link_issue unlink_issue
    list_thread_issues t3_worktree_status t3_worktree_list t3_orch_plan`,
  ),
  ...tiers(
    "delegators",
    `t3_orch_delegate t3_orch_roles delegate_task orchestrator_capabilities task_cancel
    task_status t3_workflow_stop t3_orch_tree t3_pending_request t3_orch_send t3_orch_question
    t3_orch_guidelines`,
  ),
  ...tiers("belowRoot", "t3_orch_ask_parent"),
  ...tiers("askUser", "request_secret"),
  ...tiers(
    "root",
    `t3_thread_send t3_thread_send_attachments t3_attachment_prepare_upload t3_attachment_discard
    create_threads t3_thread_launch t3_thread_import
    t3_thread_list t3_thread_search t3_thread_update t3_thread_configure t3_thread_transfer
    t3_thread_organize t3_thread_handoff t3_queue t3_worktree_handoff
    schedule_task list_scheduled_tasks delete_scheduled_task run_scheduled_task_now t3_workflow
    t3_project_list t3_project_read t3_project_create t3_project_update t3_project_delete
    t3_project_clone
    t3_environment_read t3_environment_preferences_update t3_mcp_servers_read t3_mcp_server_update
    t3_environment_links t3_environment_link t3_environment_unlink t3_theme_read t3_theme_set
    t3_achat`,
  ),
  ...tiers("never", "t3_thread_wait t3_thread_interrupt t3_fronts"),
]);

const allowsTier = (tier: Tier, policy: AgentPolicy): boolean => {
  switch (tier) {
    case "all":
      return true;
    case "delegators":
      return policy.kind !== "worker";
    case "belowRoot":
      return policy.depth >= 1;
    case "askUser":
      return policy.canAskUser;
    case "root":
      return policy.kind === "root";
    case "never":
      return false;
  }
};

export const AgentToolPolicy = {
  /** One table for MCP listing, calls and tool_search; null (a non-tree caller) allows everything, and an unknown tool is root-only. */
  allows: (toolName: string, policy: AgentPolicy | null): boolean => {
    if (policy === null) return true;
    if (toolName === WORKFLOW_SCRIPT_TOOL) {
      return policy.kind === "root" || (policy.kind === "lead" && policy.scriptsForLeads);
    }
    return allowsTier(Object.hasOwn(TOOL_TIERS, toolName) ? TOOL_TIERS[toolName]! : "root", policy);
  },
};
