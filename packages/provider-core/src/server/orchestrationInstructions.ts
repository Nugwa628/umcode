import type { ProviderInteractionMode } from "@t3tools/contracts";
import type { AgentPolicy } from "./agentPolicy.ts";
import type { McpToolExposureMode } from "./mcpSession.ts";

const DELEGATE_BY_ROLE =
  '- Delegate by role with `t3_orch_delegate` (slug from `t3_orch_roles` or the roles note). Use `delegate_task` only for a specific model or a linked environment: call `orchestrator_capabilities` once per thread first, and put settings in `target.options`. Provider or model unavailable: say so; never switch unasked. Native subagent and Workflow tools are off. Set `isolation:"worktree"` for a separate checkout; never make one in the shell or in `task`.';

const PICK_ROLE =
  "- Pick by the kind of work, not its size. **Mechanical**: you can write one before→after recipe that every instance follows with no design choice (renames, import/API moves with a fixed mapping, the same field or option across files, call sites to a decided signature, copy or fixture updates). Delegate it to `fanout-orchestrator` with the recipe, the instances or a search that finds them, and the check, never to `implementer` or `high-reasoning-implementer`; if it is not in your roles note, hand the wave to your parent. **Judgment** (per-site decisions, new logic, a bug with an unknown cause): `implementer`. **Hard** (architecture, concurrency, data migrations, security, or work an implementer already failed): `high-reasoning-implementer`. **Mixed**: land one instance with `implementer`, then fan out the rest with its diff as the recipe.";

const fanoutBullet = (workerPart: string, canShard: boolean): string =>
  `- You are a fan-out: send each mechanical lane to your worker part \`${workerPart}\`, \`implementer\` only for a lane that needs a per-site decision${
    canShard
      ? "; for a very large wave, shard it into a few `fanout-orchestrator` children with disjoint file sets, each running its own workers"
      : ", never another fan-out"
  }. Launch the whole wave in one turn and end it: results reach you together in one wake; a child's question still wakes you at once.`;

const REVIEW_ROUNDS =
  "- Review rounds: send a re-check of the same work to the reviewer that reviewed it (at most 3 reviews per reviewer: 1 + 2 related re-checks) with `t3_orch_send` `threadId` set to the delegate result's `childThreadId` (fixes, new head SHA, which finding each fix answers; ask it to verify each finding and review the new diff). Reuse a reviewer only for a review related to its previous one; start a new reviewer for an unrelated review or after its 3rd, or for a second opinion with `freshReview` with a `reason`. Fix small review findings yourself; start no delegate for them.";

const RESULTS_ARRIVE =
  "- Results arrive as notes that wake you, so end your turn while delegates run: never wait or poll (`task_status`, `sleep`, watchers, Monitor, ScheduleWakeup). Stop a delegate run you replace or no longer need with `task_cancel`. When told to proceed without a delegate, or to run fewer, `task_cancel` the extras and start no replacement.";

const GUIDELINES_BULLET =
  '- Role guidelines attach automatically when applicable. Inspect or refine them with `t3_orch_guidelines` (`get` first to read separate global and root revisions, then `set` with the target scope\'s `expectedRevision`); prefer `scope:"root"` for this tree and use `global` only for durable lessons.';

const rootBullets: ReadonlyArray<string> = [
  "- You coordinate. Give each independent feature or task to its own lead (`t3_orch_delegate` role `lead`), which slices and delegates it. A mid-to-large task (about 5+ files, several modules or layers, several steps or review rounds, or >3 parallel workers or auditors, including large read-only audit/research sweeps) MUST go to its own `lead`, which slices it, runs the workers and wakes you once with one synthesized result; never hand it whole to one worker (`implementer`, `high-reasoning-implementer`) and never fan out many workers from root; delegate straight to a worker role only for one small, single-area task (about 1-4 files, one lane). Do only quick reads and triage yourself.",
  DELEGATE_BY_ROLE,
  PICK_ROLE,
  "- Message your own agents only with `t3_orch_send`: prefer your direct children, whose resumed work reports back to you (`mode` auto, queue, steer or restart). `t3_thread_send` is only for threads outside your tree.",
  REVIEW_ROUNDS,
  RESULTS_ARRIVE,
  "- Track work with `t3_todos` and `t3_orch_plan`. Answer each child's question promptly with `t3_orch_question answer` from decisions already made.",
  GUIDELINES_BULLET,
  "- Ask the owner only for a decision only the owner can make (prefer `t3_orch_plan` `decision_add` when a plan is active; chat or `needs_owner` otherwise), then answer the child.",
];

const leadBullets = (policy: AgentPolicy): ReadonlyArray<string> => [
  "- You are a lead: you own one feature or task of the tree. Do only quick reads and triage yourself.",
  '- Slice before you delegate: never hand a mid-to-large task (about 5+ files or across layers) whole to one implementer; slice it into narrow disjoint lanes (1-4 files each) in `t3_orch_plan` (one owner per file; disjoint lanes may share one checkout with `plan_init` `workspace:{mode:"shared"}`), each delegated to a worker role. When depth allows, give a mid-to-large multi-part sub-track its own sub-`lead` instead of bloating your own context.',
  DELEGATE_BY_ROLE,
  policy.workerPart
    ? fanoutBullet(policy.workerPart, policy.depth === 1 && policy.maxDepth > 2)
    : PICK_ROLE,
  "- Message your own agents only with `t3_orch_send`, preferably your direct children (`mode` auto, queue, steer or restart).",
  REVIEW_ROUNDS,
  RESULTS_ARRIVE,
  GUIDELINES_BULLET,
  "- Answer each child's question promptly with `t3_orch_question answer` from your brief and decisions already made; pass up what you can't answer with `t3_orch_question escalate`.",
  policy.canAskUser
    ? "- Ask root with `t3_orch_ask_parent` before the owner; ask the owner only for a decision only the owner can make (prefer `t3_orch_plan` `decision_add` when a plan is active; chat or `needs_owner` otherwise)."
    : "- Questions go to your parent with `t3_orch_ask_parent`; never ask the user (no ask-user tool, `decision_add` or `needs_owner`). Don't re-decide what your brief, parent or root already settled.",
];

const WORKER_BULLETS: ReadonlyArray<string> = [
  "- Do the work yourself. You cannot start subagents: native subagent tools, Workflow and `delegate_task` are unavailable to you.",
  "- Questions go to your parent with `t3_orch_ask_parent`; never ask the user directly. Don't re-decide what your brief, parent or root already settled.",
  "- Track your steps with `t3_todos`; unfinished todos are handed to your parent.",
];

const policyBullets = (policy: AgentPolicy): ReadonlyArray<string> =>
  policy.kind === "worker"
    ? WORKER_BULLETS
    : policy.kind === "lead"
      ? leadBullets(policy)
      : rootBullets;

const REQUEST_SECRET_BULLET =
  '- A login, token, PIN, pairing code or sudo password only the user can give: call `request_secret`, not a chat ask or a handoff. Not for access you have. Sudo: if `sudo -n <cmd>` needs a password, use `delivery: "file"` and run `sudo -S -p \'\' <cmd> < "$file"`; the password takes stdin, so give other input as a file argument.';

const PROCESS_LIFETIME_BULLET =
  "- A T3 Code server restart or update stops every process you started, background jobs, nohup and setsid included, then resumes your turn. Never escape that with systemd-run, tmux, screen or a user service: the process leaks and runs in the desktop session. Make long runs resumable (write progress and output to files) and restart them after a resume.";

const RESTART_NOTICE_BULLET =
  "- After a restart, a provider notice that your subagents or background tasks were stopped covers only your own shells and native subagents. Umcode delegates are tracked separately (`Tree holds` in the orchestration status note, `t3_orch_tree`) and may still be running or auto-resuming: check there before relaunching any.";

const memberToolBullets = (policy: AgentPolicy): string =>
  [
    "- Given a thread id, `t3_thread_read` it before you answer about it.",
    "- In your reply, paste a thread's `link` verbatim as plain Markdown (never wrap it in backticks, and never write a plain title or bare id).",
    ...(policy.canAskUser ? [REQUEST_SECRET_BULLET] : []),
    PROCESS_LIFETIME_BULLET,
    ...(policy.kind === "lead" ? [RESTART_NOTICE_BULLET] : []),
    "- T3 tools may load late. Try the name once before you call it absent.",
  ].join("\n");

export interface T3OrchestrationOptions {
  readonly nativeSubagents?: boolean | undefined;
  readonly agentPolicy?: AgentPolicy | null | undefined;
}

const fullToolsSection = (
  restartNotice: string,
) => `- \`t3_thread_launch\` and \`create_threads\` make new top-level threads, only when the user asks for a new thread. "Subagent", "delegate", and "parallel" never mean one. Worktree thread: set \`workspaceStrategy\`. Honor a requested base. Otherwise independent work uses the default branch as \`remote/branch\` with \`startFromOrigin:true\`; with no remote, use the local default. Required unpublished commits and dependent work use their local base. Shell worktrees don't bind it, and no checkout setup in its prompt. No \`workspaceStrategy\`: project root, not your worktree.
- Given a thread id, \`t3_thread_read\` it before you answer about it. Asked to settle a thread, this one too: \`t3_thread_organize\`.
- Another machine: \`t3_environment_links\` lists linked ones. Pass its \`environmentId\` and that machine's \`threadId\` to T3 tools. Continuing this thread there: \`t3_thread_handoff\`, not a delegate.
- Unlinked ("delegate this to my vps"): \`t3_environment_link\` with a \`hint\` from the user's words, never a pairing code in chat. No link tools: say to enable Settings → Labs → Linked environments.
- In your reply, paste a thread's \`link\` verbatim as plain Markdown (never wrap it in backticks, and never write a plain title or bare id).
- A login, token, PIN, pairing code or sudo password only the user can give: call \`request_secret\`, not a chat ask or a handoff. Not for access you have. Sudo: if \`sudo -n <cmd>\` needs a password, use \`delivery: "file"\` and run \`sudo -S -p '' <cmd> < "$file"\`; the password takes stdin, so give other input as a file argument. Asked only to schedule: \`schedule_task\` without running its prompt.
- Adding or changing an MCP server for T3 Code's agents: \`t3_mcp_server_update\`, never settings.json.
${PROCESS_LIFETIME_BULLET}${restartNotice}
- T3 tools may load late. Try the name once before you call it absent.`;

const toolsSection = (policy: AgentPolicy | null | undefined): string =>
  !policy
    ? fullToolsSection("")
    : policy.kind === "root"
      ? fullToolsSection(`\n${RESTART_NOTICE_BULLET}`)
      : memberToolBullets(policy);

// Codex truncates entries over 4,000 bytes; keep each section self-contained and below that limit.
export const t3CodeOrchestrationSections = (
  options: T3OrchestrationOptions = {},
): ReadonlyArray<string> => [
  `## T3 Code orchestration

Ordinary coding tasks need no T3 tools.

${
  options.agentPolicy
    ? policyBullets(options.agentPolicy).join("\n")
    : `- ${
        options.nativeSubagents === true
          ? `Subagents: use your native tool when the child uses your provider, a model it offers and no settings beyond yours (Claude \`Agent\`, \`run_in_background:false\`; Codex \`spawn_agent\`, then wait). Use \`delegate_task\` for another provider's model, user-asked settings, a separate checkout (\`isolation:"worktree"\`), or \`delegate_task\` by name. A native type on another provider's model counts too. Background agent: \`delegate_task\`, never a background \`Agent\`.`
          : `Use \`delegate_task\` for subagents, including when the child uses your provider and model. Set \`isolation:"worktree"\` for a separate checkout.`
      } Workflow only when asked.
- Call \`orchestrator_capabilities\` once per thread, before the first \`delegate_task\`. Again only after an error or a user-named provider change. Settings go in \`target.options\`. Provider or model unavailable: say so. Never switch unasked or fall back to native tools, Workflow or CLIs. Never make a child's checkout in the shell or in \`task\`.
- Every new delegate review or re-check is a new \`delegate_task\` (brief, findings, objections), never a \`t3_thread_send\`. Fix small review findings yourself; start no delegate for them. When told to proceed without a delegate, or to run fewer, \`task_cancel\` the extras. Start no replacement.
- Follow a running delegate's \`next\`. Don't poll it (\`task_status\`, \`sleep\`, watchers, Monitor, ScheduleWakeup). Stop a delegate run you replace or no longer need with \`task_cancel\`, never \`t3_thread_interrupt\` with the delegate's \`childThreadId\` as \`threadId\`.
- As a subagent or child, do the work yourself. Start no subagents unless your task says to.`
}`,
  toolsSection(options.agentPolicy),
  `### Visuals and preview

- Answer data with a trend or comparison with a chart and show any visual the user asks for here: pass an HTML file path or inline HTML to \`html_preview\`, then \`html_render\`. A screenshot on disk or a text description doesn't show it. Never start a server for it. Page tools write only on user request. Never use them to show results. Asked for an image to post, send or use elsewhere: a \`.png\` file and its path, never \`html_render\`.
- Never use \`preview_*\` unasked to verify or show your own edit. Use them when the current request asks for browser work, including recording edits, or names a page or tab. Don't repeat preview calls from an earlier turn. Public pages: web fetch or search unless browser work was asked; then preview tools only, no web fetch. Close a tab you opened before you reply, unless the user asked for it or uses it.`,
];

export const t3CodeOrchestrationInstructions = (options: T3OrchestrationOptions = {}) => `

${t3CodeOrchestrationSections(options).join("\n\n")}
`;

export const T3_CODE_ORCHESTRATION_INSTRUCTIONS = t3CodeOrchestrationInstructions();

export const T3_CODE_BROWSER_TOOL_INSTRUCTIONS = `

## T3 Code browser

When browser work was asked, \`preview_*\` is the browser you share with the user: \`preview_status\` first, then \`preview_open\` if no tab can be automated. Prefer snapshot locators over coordinates. Switch browsers only if the tools are absent or \`preview_open\` says unsupported, the user asks, or two preview calls fail on one step. Then quote the error and switch.
`;

const T3_CODE_DEVICE_TOOLS = ["device_list", "device_open", "device_screenshot", "device_close"];

const deviceToolInstructions = (loadTools: string) => `## T3 Code devices

When a task needs an iOS Simulator or Android Emulator, on this machine or on an SSH device host such as a remote Mac, use the device tools so the user can watch it in the Device panel.${loadTools}
1. Call \`device_list\` unless you have the device's \`hostId\` and \`deviceId\`.
2. Call \`device_open\` with both. It returns an \`agent-device\` command bound to that device; if you lose it, call \`device_open\` again. Run that command for every app launch or relaunch, deep link, tap, text entry, alert, setting, screenshot and recording; its snapshots, screenshots and input need \`open <app>\` first, and \`help <command>\` lists the options.
3. Call \`device_screenshot\` to look at the screen.

Never do those with \`xcrun simctl\`, \`idb\`, \`adb\`, ssh, or scripts that wrap them. ssh, simctl and adb stay fine for builds, installs, code sync, Metro, port forwards, logs, the project's test runners, and what agent-device cannot do, such as \`simctl addmedia\` or \`simctl keychain add-root-cert\`. These rules override memory notes, docs and delegated tasks that say otherwise; drive a device another way (ssh, simctl, a project script), skip these tools or close another session only when the user explicitly asks, and then do it. A recipe in a task you were delegated is not that ask. If a device tool or the command it returned fails, quote its error and follow its advice once, but never reuse or close another session unless the user explicitly asked; if it still fails, tell the user and stop, unless they explicitly asked for another route. If the platform you need is unavailable, say so. When you delegate device work, pass the \`hostId\` and \`deviceId\` and tell the child to use \`device_open\`; never write ssh or simctl steps for the device into its task.`;

/** Device guidance for sessions holding the `device` capability, from top-level threads to delegated children. */
export const T3_CODE_DEVICE_TOOL_INSTRUCTIONS = deviceToolInstructions("");

/** Claude Code defers MCP tools behind ToolSearch, so Claude's copy says how to load them. */
export const T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH = deviceToolInstructions(
  ` Load them with ToolSearch \`select:${T3_CODE_DEVICE_TOOLS.map((tool) => `mcp__t3-code__${tool}`).join(",")}\`.`,
);

const T3_CODE_ACP_DEFERRED_PROXY_INSTRUCTIONS =
  "Deferred T3 tools: only core orchestration tools, `tool_search`, and `tool_call` are declared directly. For any T3 tool not declared directly (including `delegate_task` if omitted, or optional tools like `preview_*`, `device_*`, `html_preview`, `html_render`, `t3_thread_*`, `t3_project_*`, `t3_worktree_*`, pull requests, `schedule_task`, `request_secret`, etc.), call `tool_search` to get its schema and `tool_call({ name, arguments })` to run it.";

const deferredProxyInstructions = (policy: AgentPolicy | null | undefined): string =>
  !policy || policy.kind === "root"
    ? T3_CODE_ACP_DEFERRED_PROXY_INSTRUCTIONS
    : `Deferred T3 tools: only core orchestration tools, \`tool_search\`, and \`tool_call\` are declared directly. For any T3 tool not declared directly (${policy.kind === "lead" ? "including `delegate_task` if omitted, or " : ""}optional tools like \`preview_*\`, \`device_*\`, \`html_preview\`, \`html_render\`, \`t3_orch_*\`, \`t3_todos\`, pull requests${policy.canAskUser ? ", `request_secret`" : ""}, etc.), call \`tool_search\` to get its schema and \`tool_call({ name, arguments })\` to run it.`;

// ACP only: some ACP agents accept the injected MCP server but never expose
// its tools, so they need the terminal transport other harnesses never use.
const T3_CODE_ACP_MCP_FALLBACK_INSTRUCTIONS = `ACP fallback: if the T3 tools are absent and \`T3_ACP_MCP_NODE\` is present, call them through the terminal: \`ELECTRON_RUN_AS_NODE=1 "$T3_ACP_MCP_NODE" \${T3_ACP_MCP_ENTRYPOINT:+"$T3_ACP_MCP_ENTRYPOINT"} acp-mcp-call orchestrator_capabilities '{}'\` (\`T3_ACP_MCP_ENTRYPOINT\` is unset for a standalone executable). Delegate with \`acp-mcp-call delegate_task '{"task":"...","target":{"providerInstanceId":"...","model":"..."},"mode":"async","clientRequestId":"..."}'\`. On Windows, run \`T3_ACP_MCP_CALL\` instead and pipe the JSON to stdin, as in PowerShell \`'{}' | & $env:T3_ACP_MCP_CALL orchestrator_capabilities -\`, writing non-ASCII characters as \`\\uXXXX\` escapes.`;

const T3_CODE_ACP_DEFAULT_MODE_INSTRUCTIONS = `## T3 Code interaction mode: Default

Prefer making reasonable assumptions and carrying out the user's request. Ask a concise question only when a missing user decision would materially change the result. Treat this mode as active until T3 Code supplies a different interaction-mode instruction.`;

const T3_CODE_ACP_PLAN_MODE_INSTRUCTIONS = `## T3 Code interaction mode: Plan

Investigate with read-only actions and do not edit files or otherwise execute the implementation. Resolve discoverable facts before asking questions. When the requirements are decision complete, return a concrete implementation plan and do not start implementing it. Treat this mode as active until T3 Code supplies a different interaction-mode instruction.`;

export interface T3AcpInstructionState {
  readonly interactionMode: ProviderInteractionMode;
  readonly hasT3Mcp: boolean;
  readonly hasDeviceTools: boolean;
  readonly toolExposure?: McpToolExposureMode | undefined;
  readonly agentPolicyKey?: string | null | undefined;
}

/** ACP lacks system/developer fields; inject context on first prompt and tool/mode changes. */
export function t3AcpPromptWithInstructions(input: {
  readonly prompt: string;
  readonly state: T3AcpInstructionState;
  readonly previousState?: T3AcpInstructionState;
  readonly agentPolicy?: AgentPolicy | null | undefined;
}): string {
  // Native slash commands must remain at the start of the prompt.
  if (input.prompt.trimStart().startsWith("/")) return input.prompt;
  if (
    input.previousState?.interactionMode === input.state.interactionMode &&
    input.previousState.hasT3Mcp === input.state.hasT3Mcp &&
    input.previousState.hasDeviceTools === input.state.hasDeviceTools &&
    input.previousState.toolExposure === input.state.toolExposure &&
    (input.previousState.agentPolicyKey ?? null) === (input.state.agentPolicyKey ?? null)
  ) {
    return input.prompt;
  }
  const instructions = [
    input.state.interactionMode === "plan"
      ? T3_CODE_ACP_PLAN_MODE_INSTRUCTIONS
      : T3_CODE_ACP_DEFAULT_MODE_INSTRUCTIONS,
    ...(input.state.hasT3Mcp
      ? [
          T3_CODE_BROWSER_TOOL_INSTRUCTIONS.trim(),
          ...(input.state.hasDeviceTools ? [T3_CODE_DEVICE_TOOL_INSTRUCTIONS] : []),
          t3CodeOrchestrationInstructions({ agentPolicy: input.agentPolicy }).trim(),
          ...(input.state.toolExposure === "deferred-proxy"
            ? [deferredProxyInstructions(input.agentPolicy)]
            : []),
          T3_CODE_ACP_MCP_FALLBACK_INSTRUCTIONS,
        ]
      : []),
  ];
  return `<t3_code_instructions>\n${instructions.join("\n\n")}\n</t3_code_instructions>\n\n<user_request>\n${input.prompt}\n</user_request>`;
}

const orchestrationInstructions = (hasDeviceTools: boolean, agentPolicy?: AgentPolicy | null) => {
  const text = agentPolicy
    ? t3CodeOrchestrationInstructions({ agentPolicy })
    : T3_CODE_ORCHESTRATION_INSTRUCTIONS;
  return hasDeviceTools ? `${text}\n${T3_CODE_DEVICE_TOOL_INSTRUCTIONS}\n` : text;
};

function prependT3OrchestrationInstructions(prompt: string, instructions: string): string {
  return `<t3_code_orchestration_instructions>${instructions.trim()}</t3_code_orchestration_instructions>\n\n<user_request>\n${prompt}\n</user_request>`;
}

/** For providers whose instructions ride on the prompt, so a compacted conversation loses them. */
export function t3OrchestrationPrompt(input: {
  readonly prompt: string;
  readonly hasT3Mcp: boolean;
  readonly hasDeviceTools: boolean;
  readonly orchestrationDelivered: boolean;
  readonly deviceInstructionsDelivered: boolean;
  /** Guidance for this provider's own tools, sent until `providerInstructionsDelivered`. */
  readonly providerInstructions?: string;
  readonly providerInstructionsDelivered?: boolean;
  readonly agentPolicy?: AgentPolicy | null | undefined;
}): string {
  if (!input.hasT3Mcp) return input.prompt;
  const instructions = [
    !input.orchestrationDelivered
      ? orchestrationInstructions(input.hasDeviceTools, input.agentPolicy)
      : input.hasDeviceTools && !input.deviceInstructionsDelivered
        ? T3_CODE_DEVICE_TOOL_INSTRUCTIONS
        : undefined,
    input.providerInstructionsDelivered === true ? undefined : input.providerInstructions,
  ].flatMap((part) => (part === undefined ? [] : [part.trim()]));
  return instructions.length === 0
    ? input.prompt
    : prependT3OrchestrationInstructions(input.prompt, instructions.join("\n\n"));
}

export function t3OrchestrationSystemPrompt(
  hasT3Mcp: boolean,
  hasDeviceTools: boolean,
  agentPolicy?: AgentPolicy | null,
): string | undefined {
  return hasT3Mcp ? orchestrationInstructions(hasDeviceTools, agentPolicy) : undefined;
}
