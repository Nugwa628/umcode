import { assert, describe, it } from "@effect/vitest";

import { makeAgentPolicy, type AgentPolicy } from "./agentPolicy.ts";
import {
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH,
  T3_CODE_ORCHESTRATION_INSTRUCTIONS,
  t3AcpPromptWithInstructions,
  t3CodeOrchestrationInstructions,
  t3CodeOrchestrationSections,
  t3OrchestrationPrompt,
  t3OrchestrationSystemPrompt,
} from "./orchestrationInstructions.ts";

describe("T3 device instructions", () => {
  it("route device work through device_open and give Claude the line that loads the tools", () => {
    for (const intent of [
      "`device_list`",
      "`device_open`",
      "`agent-device`",
      "ssh",
      "`hostId`",
      "`deviceId`",
    ]) {
      assert.include(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, intent);
    }
    // device_open rejects `id`, which is only device_list's field for the device.
    assert.notInclude(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, "`id`");
    assert.notInclude(T3_CODE_DEVICE_TOOL_INSTRUCTIONS, "ToolSearch");
    const loadLine =
      " Load them with ToolSearch `select:mcp__t3-code__device_list,mcp__t3-code__device_open,mcp__t3-code__device_screenshot,mcp__t3-code__device_close`.";
    assert.include(T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH, loadLine);
    assert.equal(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH.replace(loadLine, ""),
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
    );
  });

  it("open the app before the returned command's snapshots, screenshots and input", () => {
    assert.include(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
      "its snapshots, screenshots and input need `open <app>` first,",
    );
  });

  it("keep the failure rule from taking over or closing a session another thread holds", () => {
    // agent-device's DEVICE_IN_USE advice is to rerun with the owner's --session or close it first.
    assert.include(
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
      "follow its advice once, but never reuse or close another session unless the user explicitly asked; if it still fails,",
    );
  });

  it("reach OpenCode and Cursor only when the session holds device access", () => {
    assert.include(t3OrchestrationSystemPrompt(true, true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(t3OrchestrationSystemPrompt(true, false), "## T3 Code devices");
    assert.isUndefined(t3OrchestrationSystemPrompt(false, true));

    const firstRun = (hasDeviceTools: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools,
        orchestrationDelivered: false,
        deviceInstructionsDelivered: false,
      });
    assert.include(firstRun(true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(firstRun(false), "## T3 Code devices");

    const laterRun = (deviceInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: true,
        orchestrationDelivered: true,
        deviceInstructionsDelivered,
      });
    assert.include(laterRun(false), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(laterRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(laterRun(true), "Check the login screen.");

    // A provider's own guidance reaches a conversation that already had the rest.
    const providerRun = (providerInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: false,
        orchestrationDelivered: true,
        deviceInstructionsDelivered: false,
        providerInstructions: "Mark awaited shells.",
        providerInstructionsDelivered,
      });
    assert.include(providerRun(false), "Mark awaited shells.");
    assert.notInclude(providerRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(providerRun(true), "Check the login screen.");
  });

  it("reach ACP agents again when device access changes mid-thread", () => {
    const state = { interactionMode: "default", hasT3Mcp: true, hasDeviceTools: false } as const;
    const withDevices = t3AcpPromptWithInstructions({
      prompt: "Check the login screen.",
      state: { ...state, hasDeviceTools: true },
      previousState: state,
    });
    assert.include(withDevices, T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.equal(
      t3AcpPromptWithInstructions({ prompt: "Again.", state, previousState: state }),
      "Again.",
    );
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "## T3 Code devices");
    const withProxy = t3AcpPromptWithInstructions({
      prompt: "Render a chart.",
      state: { ...state, toolExposure: "deferred-proxy" },
    });
    assert.include(withProxy, "including `delegate_task`");
    assert.include(withProxy, "tool_call({ name, arguments })");
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "tool_call(");
  });
});

const policyFor = (kind: "root" | "lead" | "worker", depth: number) =>
  makeAgentPolicy({
    kind,
    depth,
    maxDepth: 3,
    scriptsForLeads: true,
    nativeTodos: kind === "worker",
  });

const TIERS = {
  root: policyFor("root", 0),
  lead1: policyFor("lead", 1),
  leadN: policyFor("lead", 2),
  worker1: policyFor("worker", 1),
  workerN: policyFor("worker", 3),
} as const;

const FANOUT = makeAgentPolicy({
  ...policyFor("lead", 1),
  workerPart: "mechanical-implementer",
});

const bytes = (text: string) => new TextEncoder().encode(text).length;
const sha256 = async (text: string) =>
  Array.from(
    new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text))),
    (byte) => byte.toString(16).padStart(2, "0"),
  ).join("");
const sectionsOf = (policy: AgentPolicy | undefined) =>
  t3CodeOrchestrationSections({ agentPolicy: policy });
const textOf = (policy: AgentPolicy | undefined) => sectionsOf(policy).join("\n\n");
const proxyOf = (policy?: AgentPolicy) =>
  t3AcpPromptWithInstructions({
    prompt: "x",
    state: {
      interactionMode: "default",
      hasT3Mcp: true,
      hasDeviceTools: false,
      toolExposure: "deferred-proxy",
    },
    agentPolicy: policy,
  });
const proxyLine = (policy?: AgentPolicy) => {
  const prompt = proxyOf(policy);
  const start = prompt.indexOf("Deferred T3 tools");
  return prompt.slice(start, prompt.indexOf("\n", start));
};

// sha256 and byte length of each section on main (5803e48ca5) plus the Umcode thread link, process-lifetime and `threadId` wording, without and with nativeSubagents.
const MAIN_SECTIONS: Array<[number, string]> = [
  [1226, "805b2ab1e9f83c47e79359fcdeef7c83ecef33254314019ef5fe08a7d52d39ba"],
  [2153, "3052f7a853e9a99592836a47b312595338f625da80919d53a76ebb445794a6ac"],
  [867, "ac7bb65afd9126b9de59b27c3cf4643f702f3b0cbe65b99af149014fe6ec7597"],
];
const MAIN_NATIVE_FIRST: [number, string] = [
  1537,
  "9c045da56d3d607613fa3e0f09f51f0487884c212358be51f15947bf5b371a61",
];
const MAIN_FULL = "9c34ab38f225ee27a607c81dcd51ca3af3a58b4e0afa6b20db42d34aaaa64626";
const MAIN_PROXY =
  "Deferred T3 tools: only core orchestration tools, `tool_search`, and `tool_call` are declared directly. For any T3 tool not declared directly (including `delegate_task` if omitted, or optional tools like `preview_*`, `device_*`, `html_preview`, `html_render`, `t3_thread_*`, `t3_project_*`, `t3_worktree_*`, pull requests, `schedule_task`, `request_secret`, etc.), call `tool_search` to get its schema and `tool_call({ name, arguments })` to run it.";

describe("T3 orchestration instructions by agent policy", () => {
  it("never steers non-members to native subagents unless asked", () => {
    const [section] = t3CodeOrchestrationSections();
    assert.include(section, "Use `delegate_task` for subagents");
    assert.notInclude(section, "Claude `Agent`");
    assert.notInclude(section, "spawn_agent");
    assert.include(T3_CODE_ORCHESTRATION_INSTRUCTIONS, "Use `delegate_task` for subagents");
    const [native] = t3CodeOrchestrationSections({ nativeSubagents: true });
    assert.include(native, "Claude `Agent`");
  });

  it("keeps non-member sections identical with or without a null policy", () => {
    assert.deepEqual(
      t3CodeOrchestrationSections({ agentPolicy: null }),
      t3CodeOrchestrationSections(),
    );
  });

  it("keeps the non-tree text byte-identical to main", async () => {
    const measured = async (sections: ReadonlyArray<string>) =>
      Promise.all(
        sections.map(async (section): Promise<[number, string]> => [
          bytes(section),
          await sha256(section),
        ]),
      );
    assert.deepEqual(await measured(t3CodeOrchestrationSections()), MAIN_SECTIONS);
    assert.deepEqual(
      await measured(t3CodeOrchestrationSections({ agentPolicy: null })),
      MAIN_SECTIONS,
    );
    assert.deepEqual(await measured(t3CodeOrchestrationSections({ nativeSubagents: true })), [
      MAIN_NATIVE_FIRST,
      MAIN_SECTIONS[1]!,
      MAIN_SECTIONS[2]!,
    ]);
    assert.equal(await sha256(T3_CODE_ORCHESTRATION_INSTRUCTIONS), MAIN_FULL);
    assert.equal(proxyLine(), MAIN_PROXY);
    assert.equal(proxyLine(TIERS.root), MAIN_PROXY);
  });

  it("tells every tier to paste thread links as plain Markdown, never in backticks", () => {
    for (const policy of [undefined, ...Object.values(TIERS), FANOUT]) {
      assert.include(textOf(policy), "never wrap it in backticks");
    }
  });

  it("tells every tier a server restart stops its processes and not to escape with systemd-run", () => {
    for (const policy of [undefined, ...Object.values(TIERS), FANOUT]) {
      const sections = sectionsOf(policy).filter((section) =>
        section.includes("A T3 Code server restart or update stops every process you started"),
      );
      assert.lengthOf(sections, 1);
      assert.include(
        sections[0],
        "Never escape that with systemd-run, tmux, screen or a user service: the process leaks and runs in the desktop session. Make long runs resumable (write progress and output to files) and restart them after a resume.",
      );
      assert.isBelow(bytes(sections[0]!), 4000);
    }
  });

  it("keeps every section of every tier under Codex's 4,000-byte entry limit", () => {
    const fanout2 = makeAgentPolicy({
      ...policyFor("lead", 2),
      workerPart: "mechanical-implementer",
    });
    const fanoutMax2 = makeAgentPolicy({ ...FANOUT, maxDepth: 2 });
    const policies = [undefined, ...Object.values(TIERS), FANOUT, fanout2, fanoutMax2];
    for (const policy of policies) {
      for (const section of sectionsOf(policy)) {
        assert.isBelow(bytes(section), 4000);
      }
    }
  });

  it("tells root and leads to pick a role by the kind of work, and a fan-out to use its worker part", () => {
    for (const tier of [TIERS.root, TIERS.lead1, TIERS.leadN]) {
      const [section] = sectionsOf(tier);
      assert.include(section, "- Pick by the kind of work, not its size. **Mechanical**:");
      assert.include(section, "Delegate it to `fanout-orchestrator` with the recipe");
      assert.include(section, "**Mixed**: land one instance with `implementer`");
      assert.notInclude(section, "You are a fan-out");
    }
    const [fanout] = sectionsOf(FANOUT);
    assert.include(
      fanout,
      "- You are a fan-out: send each mechanical lane to your worker part `mechanical-implementer`, `implementer` only for a lane that needs a per-site decision; for a very large wave, shard it into a few `fanout-orchestrator` children with disjoint file sets, each running its own workers. Launch the whole wave in one turn and end it: results reach you together in one wake; a child's question still wakes you at once.",
    );
    assert.notInclude(fanout, "Pick by the kind of work");
    for (const tier of [TIERS.worker1, TIERS.workerN]) {
      const [section] = sectionsOf(tier);
      assert.notInclude(section, "Pick by the kind of work");
      assert.notInclude(section, "You are a fan-out");
    }
  });

  it("lets only a depth-1 fan-out with room below it shard a very large wave", () => {
    const fanoutAt = (depth: number, maxDepth: number) =>
      makeAgentPolicy({
        ...policyFor("lead", depth),
        maxDepth,
        workerPart: "mechanical-implementer",
      });
    const shard = "shard it into a few `fanout-orchestrator` children with disjoint file sets";
    assert.include(sectionsOf(fanoutAt(1, 3))[0], shard);
    assert.notInclude(sectionsOf(fanoutAt(1, 3))[0], "never another fan-out");
    for (const [depth, maxDepth] of [
      [2, 3],
      [1, 2],
    ] as const) {
      const [section] = sectionsOf(fanoutAt(depth, maxDepth));
      assert.include(
        section,
        "`implementer` only for a lane that needs a per-site decision, never another fan-out.",
      );
      assert.notInclude(section, "fanout-orchestrator");
    }
  });

  it("tells root and leads, never workers, that a restart notice does not cover Umcode delegates", () => {
    const restartNotice =
      "After a restart, a provider notice that your subagents or background tasks were stopped covers only your own shells and native subagents.";
    for (const [name, tier] of Object.entries(TIERS)) {
      const [, tools] = sectionsOf(tier);
      assert.equal(tools!.includes(restartNotice), tier.kind !== "worker", name);
      assert.equal(textOf(tier).includes("`Tree holds`"), tier.kind !== "worker", name);
    }
    assert.include(sectionsOf(TIERS.root)[1], "check there before relaunching any.");
    assert.notInclude(sectionsOf(TIERS.root)[0], restartNotice);
    assert.include(sectionsOf(FANOUT)[1], restartNotice);
    assert.notInclude(textOf(undefined), restartNotice);
  });

  it("offers t3_orch_guidelines to the root and to delegating leads, never to workers", () => {
    for (const [name, tier] of Object.entries(TIERS)) {
      const delegates = tier.kind !== "worker";
      assert.equal(textOf(tier).includes("t3_orch_guidelines"), delegates, name);
    }
    // A lead at the depth cap runs under the worker policy and cannot delegate.
    assert.notInclude(textOf(policyFor("worker", 3)), "t3_orch_guidelines");
    for (const section of t3CodeOrchestrationSections()) {
      assert.notInclude(section, "t3_orch_guidelines");
    }
    for (const tier of [TIERS.root, TIERS.lead1, TIERS.leadN]) {
      const [section] = sectionsOf(tier);
      assert.include(section, "`get` first to read separate global and root revisions");
      assert.include(section, 'prefer `scope:"root"` for this tree');
    }
  });

  it("never tells a tree member to wait, or to use the retired ask_parent form", () => {
    for (const tier of Object.values(TIERS)) {
      for (const text of [textOf(tier), proxyOf(tier)]) {
        assert.notInclude(text, "t3_thread_wait");
        assert.notInclude(text, "t3_orch_question ask_parent");
        assert.notInclude(text, "t3_thread_interrupt");
      }
    }
  });

  it("hides the outside-the-tree tools from leads and workers", () => {
    for (const tier of [TIERS.lead1, TIERS.leadN, TIERS.worker1, TIERS.workerN]) {
      for (const text of [textOf(tier), proxyLine(tier)]) {
        for (const hidden of [
          "t3_thread_send",
          "t3_project_",
          "schedule_task",
          "t3_thread_launch",
        ]) {
          assert.notInclude(text, hidden);
        }
      }
    }
  });

  it("offers request_secret only to members who can ask the user", () => {
    for (const [name, tier] of Object.entries(TIERS)) {
      const expected = tier.canAskUser;
      assert.equal(textOf(tier).includes("request_secret"), expected, name);
      assert.equal(proxyLine(tier).includes("request_secret"), expected, name);
    }
  });

  it("gives leads and workers only the tool bullets they can use", () => {
    for (const tier of [TIERS.lead1, TIERS.leadN, TIERS.worker1, TIERS.workerN]) {
      const tools = sectionsOf(tier)[1]!;
      assert.include(tools, "`t3_thread_read`");
      assert.include(tools, "`link`");
      assert.include(tools, "T3 tools may load late.");
      for (const hidden of ["t3_environment_link", "t3_mcp_server_update", "t3_thread_organize"]) {
        assert.notInclude(tools, hidden);
      }
    }
    const [, rootTools] = sectionsOf(TIERS.root);
    assert.include(rootTools, "`t3_thread_launch`");
    assert.include(rootTools, "`request_secret`");
    assert.include(rootTools, "`schedule_task`");
  });

  it("tells the root to give each feature to a lead and message its own agents with t3_orch_send", () => {
    const [section] = sectionsOf(TIERS.root);
    for (const part of [
      "Give each independent feature or task to its own lead (`t3_orch_delegate` role `lead`)",
      "including large read-only audit/research sweeps",
      "delegate straight to a worker role only for one small, single-area task",
      "quick reads and triage yourself",
      "`delegate_task` only for a specific model or a linked environment",
      "Native subagent and Workflow tools are off",
      "Message your own agents only with `t3_orch_send`: prefer your direct children",
      "`t3_thread_send` is only for threads outside your tree",
      "with `t3_orch_send` `threadId` set to the delegate result's `childThreadId`",
      "`freshReview` with a `reason`",
      "`task_cancel`",
      "end your turn while delegates run",
      "`t3_todos` and `t3_orch_plan`",
      "`t3_orch_question answer`",
      "only the owner can make",
      "prefer `t3_orch_plan` `decision_add` when a plan is active",
    ]) {
      assert.include(section, part);
    }
    assert.notInclude(section, "ask_parent");
  });

  it("sends mid-to-large tasks to a lead from root and slices them or gives a sub-lead from a lead, under the byte limit", () => {
    const [root] = sectionsOf(TIERS.root);
    for (const part of [
      "A mid-to-large task (about 5+ files, several modules or layers, several steps or review rounds, or >3 parallel workers or auditors",
      "MUST go to its own `lead`",
      "never hand it whole to one worker (`implementer`, `high-reasoning-implementer`)",
      "never fan out many workers from root",
      "(about 1-4 files, one lane)",
    ]) {
      assert.include(root, part);
    }
    for (const lead of [TIERS.lead1, TIERS.leadN]) {
      const [section] = sectionsOf(lead);
      for (const part of [
        "never hand a mid-to-large task (about 5+ files or across layers) whole to one implementer",
        "narrow disjoint lanes (1-4 files each)",
        "give a mid-to-large multi-part sub-track its own sub-`lead`",
      ]) {
        assert.include(section, part);
      }
    }
    for (const tier of [TIERS.root, TIERS.lead1, TIERS.leadN]) {
      for (const section of sectionsOf(tier)) assert.isBelow(bytes(section), 4000);
    }
  });

  it("drops the contradicting generic bullets for every policy kind", () => {
    for (const tier of Object.values(TIERS)) {
      const [section] = sectionsOf(tier);
      for (const stale of [
        "never a `t3_thread_send`",
        "Every new delegate review or re-check is a new",
        "As a subagent or child, do the work yourself. Start no subagents unless your task says to.",
        "Claude `Agent`",
        "Workflow only when asked",
      ]) {
        assert.notInclude(section, stale);
      }
    }
  });

  it("makes leads own one feature, slice before delegating, and ask their parent", () => {
    for (const lead of [TIERS.lead1, TIERS.leadN]) {
      const [section] = sectionsOf(lead);
      for (const part of [
        "You are a lead: you own one feature or task of the tree.",
        "Slice before you delegate",
        "`t3_orch_plan`",
        '`plan_init` `workspace:{mode:"shared"}`',
        "never hand a mid-to-large task (about 5+ files or across layers) whole to one implementer",
        "`t3_orch_delegate`",
        "Message your own agents only with `t3_orch_send`, preferably your direct children",
        "with `t3_orch_send` `threadId` set to the delegate result's `childThreadId`",
        "`t3_orch_question answer`",
        "`t3_orch_question escalate`",
        "`t3_orch_ask_parent`",
      ]) {
        assert.include(section, part);
      }
    }
    const [lead1] = sectionsOf(TIERS.lead1);
    assert.include(lead1, "Ask root with `t3_orch_ask_parent` before the owner");
    assert.include(lead1, "prefer `t3_orch_plan` `decision_add` when a plan is active");
    const [leadN] = sectionsOf(TIERS.leadN);
    assert.include(leadN, "Questions go to your parent with `t3_orch_ask_parent`");
    assert.include(leadN, "never ask the user (no ask-user tool, `decision_add` or `needs_owner`)");
    assert.notInclude(leadN, "Ask root");
  });

  it("tells workers at every depth to do the work themselves and never ask the user", () => {
    for (const worker of [TIERS.worker1, TIERS.workerN]) {
      const [section] = sectionsOf(worker);
      assert.include(section, "Do the work yourself. You cannot start subagents");
      assert.include(section, "Questions go to your parent with `t3_orch_ask_parent`");
      assert.include(section, "never ask the user directly");
      assert.include(section, "`t3_todos`");
      assert.notInclude(section, "before asking the user");
      assert.notInclude(section, "t3_orch_delegate");
      assert.notInclude(section, "task_cancel");
      assert.notInclude(section, "t3_orch_send");
    }
  });

  it("lists in the deferred-proxy text only the tools each tier can call", () => {
    for (const tier of [TIERS.lead1, TIERS.leadN, TIERS.worker1, TIERS.workerN]) {
      const line = proxyLine(tier);
      for (const part of ["`preview_*`", "`device_*`", "`html_preview`", "`html_render`"]) {
        assert.include(line, part);
      }
      for (const part of ["`t3_orch_*`", "`t3_todos`", "pull requests"]) {
        assert.include(line, part);
      }
      assert.include(line, "`tool_call({ name, arguments })`");
    }
    assert.include(proxyLine(TIERS.leadN), "including `delegate_task` if omitted");
    assert.notInclude(proxyLine(TIERS.workerN), "delegate_task");
  });

  it("carries the policy into every prompt channel", () => {
    const worker = policyFor("worker", 2);
    assert.include(
      t3OrchestrationSystemPrompt(true, false, worker) ?? "",
      "You cannot start subagents",
    );
    assert.notInclude(t3OrchestrationSystemPrompt(true, false) ?? "", "You cannot start subagents");
    const firstRun = t3OrchestrationPrompt({
      prompt: "Go.",
      hasT3Mcp: true,
      hasDeviceTools: false,
      orchestrationDelivered: false,
      deviceInstructionsDelivered: false,
      agentPolicy: worker,
    });
    assert.include(firstRun, "You cannot start subagents");
    assert.include(
      t3CodeOrchestrationInstructions({ agentPolicy: policyFor("root", 0) }),
      "You coordinate.",
    );
  });

  it("reinjects ACP instructions when the policy changes and not otherwise", () => {
    const state = { interactionMode: "default", hasT3Mcp: true, hasDeviceTools: false } as const;
    const worker = policyFor("worker", 1);
    const first = t3AcpPromptWithInstructions({
      prompt: "Go.",
      state: { ...state, agentPolicyKey: worker.key },
      agentPolicy: worker,
    });
    assert.include(first, "You cannot start subagents");
    assert.equal(
      t3AcpPromptWithInstructions({
        prompt: "Again.",
        state: { ...state, agentPolicyKey: worker.key },
        previousState: { ...state, agentPolicyKey: worker.key },
        agentPolicy: worker,
      }),
      "Again.",
    );
    const root = policyFor("root", 0);
    const promoted = t3AcpPromptWithInstructions({
      prompt: "Now coordinate.",
      state: { ...state, agentPolicyKey: root.key },
      previousState: state,
      agentPolicy: root,
    });
    assert.include(promoted, "You coordinate.");
    assert.equal(
      t3AcpPromptWithInstructions({
        prompt: "Same.",
        state: { ...state, agentPolicyKey: null },
        previousState: state,
      }),
      "Same.",
    );
  });

  it("keys policies by every field that changes behaviour", () => {
    const base = policyFor("lead", 1);
    assert.notEqual(base.key, policyFor("worker", 1).key);
    assert.notEqual(base.key, policyFor("lead", 2).key);
    assert.notEqual(base.key, makeAgentPolicy({ ...base, scriptsForLeads: false }).key);
    assert.equal(base.key, policyFor("lead", 1).key);
    assert.isFalse(policyFor("worker", 2).canAskUser);
    assert.isFalse(policyFor("worker", 1).canAskUser);
    assert.isFalse(policyFor("lead", 2).canAskUser);
    assert.isTrue(base.canAskUser);
    assert.isTrue(policyFor("root", 0).canAskUser);
    assert.match(base.key, /^v2:lead:1\/3:s1:t0:u1$/);
    assert.isFalse(base.nativeSubagents);
    assert.equal(FANOUT.key, "v2:lead:1/3:s1:t0:u1:w:mechanical-implementer");
  });
});
