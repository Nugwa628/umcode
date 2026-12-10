export * from "@t3tools/contracts/fork/opsWire";
// Web-side names for the shared schemas; the ops tree carries OpsTreeNode.
export {
  ModeView as Mode,
  NodeStatus as TreeStatus,
  OpsTreeNode as TreeNode,
  OrchErrorResponse as OrchestrationErrorResponse,
  SetModeRequest as ModeRequest,
} from "@t3tools/contracts/fork/opsWire";
