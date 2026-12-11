import { makeAgentPolicy } from "@t3tools/provider-core/server/agentPolicy";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { AChatToolkit } from "../fork/achat/mcp.ts";
import { FrontsToolkit } from "../fork/fronts/mcp.ts";
import { OrchToolkit } from "../fork/orchestration/mcp.ts";
import { PlanToolkit } from "../fork/orchestration/planTool.ts";
import { QuestionToolkit } from "../fork/orchestration/questionTool.ts";
import { OrchRolesToolkit } from "../fork/orchestration/roles/mcp.ts";
import { SendToolkit } from "../fork/orchestration/sendTool.ts";
import { TodosToolkit } from "../fork/orchestration/todosTool.ts";
import { WorkflowScriptToolkit } from "../fork/workflows/mcp.ts";
import { WORKFLOW_SCRIPT_TOOL } from "../fork/workflows/wire.ts";
import { AttachmentToolkit } from "../mcp/toolkits/attachment/tools.ts";
import { DeviceToolkit } from "../mcp/toolkits/device/tools.ts";
import { EnvironmentToolkit } from "../mcp/toolkits/environment/tools.ts";
import { FeedbackToolkit } from "../mcp/toolkits/feedback/tools.ts";
import { HtmlToolkit } from "../mcp/toolkits/html/tools.ts";
import { IssuesToolkit } from "../mcp/toolkits/issues/tools.ts";
import { MessageToolkit } from "../mcp/toolkits/message/tools.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import { PreviewToolkit } from "../mcp/toolkits/preview/tools.ts";
import { PreviewControlsToolkit } from "../mcp/toolkits/previewControls/tools.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import { PullRequestsToolkit } from "../mcp/toolkits/pullRequests/tools.ts";
import { ThemeToolkit } from "../mcp/toolkits/theme/tools.ts";
import { ThreadToolkit } from "../mcp/toolkits/thread/tools.ts";
import { ToolSearchToolkit } from "../mcp/toolkits/toolSearch/tools.ts";
import { WorkflowToolkit } from "../mcp/toolkits/workflow/tools.ts";
import { WorktreeToolkit } from "../mcp/toolkits/worktree/tools.ts";
import { AgentPolicyService, AgentToolPolicy, TOOL_TIERS, layer, resolver } from "./AgentPolicy.ts";

const policy = (
  kind: "root" | "lead" | "worker",
  options: { depth?: number; scriptsForLeads?: boolean } = {},
) =>
  makeAgentPolicy({
    kind,
    depth: options.depth ?? (kind === "root" ? 0 : 1),
    maxDepth: 3,
    scriptsForLeads: options.scriptsForLeads ?? true,
    nativeTodos: kind === "worker",
  });

const root = policy("root");
const lead1 = policy("lead");
const leadN = policy("lead", { depth: 2 });
const worker1 = policy("worker");
const worker3 = policy("worker", { depth: 3 });
const scriptWorker = policy("worker", { depth: 2, scriptsForLeads: false });

const EXPECTED: Readonly<Record<string, readonly [boolean, boolean, boolean, boolean]>> = {
  // [root, lead1, leadN, any worker]
  t3_orch_delegate: [true, true, true, false],
  t3_orch_roles: [true, true, true, false],
  delegate_task: [true, true, true, false],
  orchestrator_capabilities: [true, true, true, false],
  t3_orch_plan: [true, true, true, true],
  task_cancel: [true, true, true, false],
  task_status: [true, true, true, false],
  t3_workflow_stop: [true, true, true, false],
  t3_orch_tree: [true, true, true, false],
  t3_pending_request: [true, true, true, false],
  t3_orch_question: [true, true, true, false],
  t3_orch_send: [true, true, true, false],
  t3_orch_guidelines: [true, true, true, false],
  t3_orch_ask_parent: [false, true, true, true],
  t3_todos: [true, true, true, true],
  t3_thread_read: [true, true, true, true],
  t3_submit_output: [true, true, true, true],
  t3_background_wait: [true, true, true, true],
  send_to_user: [true, true, true, true],
  t3_feedback: [true, true, true, true],
  tool_search: [true, true, true, true],
  tool_call: [true, true, true, true],
  preview_open: [true, true, true, true],
  html_render: [true, true, true, true],
  device_list: [true, true, true, true],
  pull_request_create: [true, true, true, true],
  list_issues: [true, true, true, true],
  t3_worktree_status: [true, true, true, true],
  request_secret: [true, true, false, false],
  t3_thread_send: [true, false, false, false],
  t3_thread_send_attachments: [true, false, false, false],
  t3_attachment_prepare_upload: [true, false, false, false],
  t3_attachment_discard: [true, false, false, false],
  create_threads: [true, false, false, false],
  t3_thread_launch: [true, false, false, false],
  t3_thread_import: [true, false, false, false],
  t3_thread_list: [true, false, false, false],
  t3_thread_update: [true, false, false, false],
  t3_queue: [true, false, false, false],
  t3_worktree_handoff: [true, false, false, false],
  schedule_task: [true, false, false, false],
  t3_workflow: [true, false, false, false],
  t3_project_list: [true, false, false, false],
  t3_environment_read: [true, false, false, false],
  t3_theme_set: [true, false, false, false],
  t3_achat: [true, false, false, false],
  t3_thread_wait: [false, false, false, false],
  t3_thread_interrupt: [false, false, false, false],
  t3_fronts: [false, false, false, false],
};

it("follows the tier table for every member shape", () => {
  for (const [tool, [forRoot, forLead1, forLeadN, forWorker]] of Object.entries(EXPECTED)) {
    expect(AgentToolPolicy.allows(tool, root), `root ${tool}`).toBe(forRoot);
    expect(AgentToolPolicy.allows(tool, lead1), `lead1 ${tool}`).toBe(forLead1);
    expect(AgentToolPolicy.allows(tool, leadN), `leadN ${tool}`).toBe(forLeadN);
    for (const worker of [worker1, worker3, scriptWorker]) {
      expect(AgentToolPolicy.allows(tool, worker), `worker@${worker.depth} ${tool}`).toBe(
        forWorker,
      );
    }
  }
});

it("lets leads run scripts only when the root allows it", () => {
  expect(AgentToolPolicy.allows("t3_workflow_script", root)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", lead1)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", leadN)).toBe(true);
  expect(
    AgentToolPolicy.allows("t3_workflow_script", policy("lead", { scriptsForLeads: false })),
  ).toBe(false);
  expect(
    AgentToolPolicy.allows("t3_workflow_script", policy("root", { scriptsForLeads: false })),
  ).toBe(true);
  for (const worker of [worker1, worker3, scriptWorker]) {
    expect(AgentToolPolicy.allows("t3_workflow_script", worker)).toBe(false);
  }
});

it("allows every tool when there is no policy", () => {
  for (const tool of Object.keys(EXPECTED)) expect(AgentToolPolicy.allows(tool, null)).toBe(true);
  expect(AgentToolPolicy.allows("t3_workflow_script", null)).toBe(true);
  expect(AgentToolPolicy.allows("some_future_tool", null)).toBe(true);
});

it("keeps an unknown tool root-only and never reads inherited keys as rows", () => {
  expect(AgentToolPolicy.allows("some_future_tool", root)).toBe(true);
  for (const member of [lead1, leadN, worker1, worker3, scriptWorker]) {
    expect(AgentToolPolicy.allows("some_future_tool", member)).toBe(false);
    expect(AgentToolPolicy.allows("toString", member)).toBe(false);
  }
  expect(AgentToolPolicy.allows("toString", root)).toBe(true);
  expect(Object.hasOwn(TOOL_TIERS, "toString")).toBe(false);
});

const registeredToolNames = () => {
  const toolkits: ReadonlyArray<{ readonly tools: Readonly<Record<string, unknown>> }> = [
    PreviewToolkit,
    OrchestratorToolkit,
    ThreadToolkit,
    WorkflowToolkit,
    AttachmentToolkit,
    ProjectToolkit,
    FeedbackToolkit,
    EnvironmentToolkit,
    ThemeToolkit,
    PreviewControlsToolkit,
    WorktreeToolkit,
    PullRequestsToolkit,
    IssuesToolkit,
    DeviceToolkit,
    HtmlToolkit,
    MessageToolkit,
    ToolSearchToolkit,
    OrchToolkit,
    TodosToolkit,
    QuestionToolkit,
    SendToolkit,
    PlanToolkit,
    OrchRolesToolkit,
    FrontsToolkit,
    AChatToolkit,
    WorkflowScriptToolkit,
  ];
  return new Set([...toolkits.flatMap((toolkit) => Object.keys(toolkit.tools)), "tool_call"]);
};

it("gives every registered T3 tool a tier row", () => {
  const names = registeredToolNames();
  expect(names.size).toBeGreaterThan(100);
  const missing = [...names].filter(
    (name) => name !== WORKFLOW_SCRIPT_TOOL && !Object.hasOwn(TOOL_TIERS, name),
  );
  expect(missing).toEqual([]);
});

it("has no tier row for a tool that is not registered", () => {
  const names = registeredToolNames();
  const stale = Object.keys(TOOL_TIERS).filter((name) => !names.has(name));
  expect(stale).toEqual([]);
});

it.effect("resolves to null without a service and to the service's policy with one", () =>
  Effect.gen(function* () {
    const none = yield* resolver;
    expect(none("thread-1" as never)).toBeNull();
    const withDefault = yield* resolver.pipe(Effect.provide(layer));
    expect(withDefault("thread-1" as never)).toBeNull();
    const custom = yield* resolver.pipe(
      Effect.provideService(AgentPolicyService, { forThread: () => lead1 }),
    );
    expect(custom("thread-1" as never)).toBe(lead1);
  }),
);

it("gives every tree member t3_orch_plan", () => {
  for (const member of [root, lead1, leadN, worker1, worker3, scriptWorker]) {
    expect(AgentToolPolicy.allows("t3_orch_plan", member), member.key).toBe(true);
  }
  expect(AgentToolPolicy.allows("t3_orch_plan", null)).toBe(true);
});
