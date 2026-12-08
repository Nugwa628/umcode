export type AgentPolicyKind = "root" | "lead" | "worker";

export interface AgentPolicy {
  readonly kind: AgentPolicyKind;
  readonly depth: number;
  readonly maxDepth: number;
  readonly scriptsForLeads: boolean;
  readonly nativeSubagents: false;
  readonly nativeTodos: boolean;
  readonly canAskUser: boolean;
  readonly planReviewer?: boolean;
  readonly workerPart?: string | undefined;
  readonly key: string;
}

export type AgentPolicyFields = Omit<AgentPolicy, "key" | "nativeSubagents" | "canAskUser">;

export const makeAgentPolicy = (fields: AgentPolicyFields): AgentPolicy => {
  const canAskUser = fields.kind === "root" || (fields.kind === "lead" && fields.depth === 1);
  return {
    ...fields,
    nativeSubagents: false,
    canAskUser,
    key: [
      "v2",
      fields.kind,
      `${fields.depth}/${fields.maxDepth}`,
      fields.scriptsForLeads ? "s1" : "s0",
      fields.nativeTodos ? "t1" : "t0",
      canAskUser ? "u1" : "u0",
      ...(fields.planReviewer === true ? ["r1"] : []),
      ...(fields.workerPart ? [`w:${fields.workerPart}`] : []),
    ].join(":"),
  };
};
