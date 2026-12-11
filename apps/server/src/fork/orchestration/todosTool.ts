import { NodeId, OrchestratorMcpFailure, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { readLive } from "../fronts/liveItems.ts";
import { requireMember } from "./gate.ts";
import { OrchStore } from "./store.ts";
import type { TodoRow } from "./todoStore.ts";
import {
  ackHandedUp,
  afterAgentWrite,
  assignTodo,
  logTodo,
  openCountOf,
  recheckSet,
  setFront,
  setStatus,
  slugFromTitle,
  todoView,
  upsertTodo,
} from "./todos.ts";
import { orchestrationMembersOnly } from "./visibility.ts";
import { TodosToolInput, TodosToolResult } from "./wire.ts";

const TodosTool = Tool.make("t3_todos", {
  description:
    "This thread's todo list. `upsert` by `id` (default: slug of `title`) with `doneCondition`, `checklist`, and optional `status`; `status` pending | in_progress | done | dropped; `front` parks an open todo (parked | needs_owner, `why`, `unparkCondition`) or clears it with null; `assign` gives it to a direct child (`owner.taskId`); `log` adds a journal line; `ack_handed_up` marks todos handed up from a child as seen (`ids`, or every untouched one when omitted) without changing their status. `list` reads yours, or a descendant's with `threadId`. Never add running delegates, watched PRs or linked issues; they are tracked already.",
  parameters: TodosToolInput,
  success: TodosToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Track this thread's todos")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const TodosToolkit = Toolkit.make(TodosTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const needs = <A>(value: A | undefined, message: string) =>
  value === undefined ? Effect.fail(invalid(message)) : Effect.succeed(value);

const isDescendant = Effect.fn("orchestration.todos.isDescendant")(function* (
  ancestor: string,
  threadId: string,
) {
  const store = yield* OrchStore;
  let cursor = (yield* store.getMember(threadId))?.parentThreadId ?? null;
  for (let hops = 0; cursor !== null && hops < 64; hops++) {
    if (cursor === ancestor) return true;
    cursor = (yield* store.getMember(cursor))?.parentThreadId ?? null;
  }
  return false;
});

/** `owner` must name a direct child; a taskId resolves through the caller's subagent records. */
const resolveOwner = Effect.fn("orchestration.todos.resolveOwner")(function* (
  callerId: string,
  owner: NonNullable<NonNullable<TodosToolInput["owner"]>>,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  let childId: string | undefined = owner.threadId;
  if (childId === undefined && owner.taskId !== undefined) {
    const { subagents } = yield* threads.getThreadRecords(ThreadId.make(callerId), ["subagents"], {
      subagentIds: [NodeId.make(owner.taskId)],
    });
    childId = subagents[0]?.childThreadId ?? undefined;
    if (childId === undefined) return yield* invalid(`No child thread for task ${owner.taskId}.`);
  }
  if (childId === undefined) return yield* invalid("assign needs owner.taskId or owner.threadId.");
  const member = yield* store.getMember(childId);
  if (member === null || member.deletedAt !== null || member.parentThreadId !== callerId) {
    return yield* invalid("owner must be a direct child of this thread.");
  }
  return childId;
});

const write = Effect.fn("orchestration.todos.write")(function* (
  callerId: string,
  input: TodosToolInput,
) {
  const store = yield* OrchStore;
  switch (input.action) {
    case "upsert": {
      const id = input.id ?? (input.title === undefined ? undefined : slugFromTitle(input.title));
      return yield* upsertTodo(
        store,
        callerId,
        {
          id: yield* needs(id, "upsert needs id or title."),
          title: input.title,
          status: input.status,
          doneCondition: input.doneCondition,
          ref: input.ref,
          checklist: input.checklist,
          ...(input.front !== undefined && input.front !== null ? { front: input.front } : {}),
        },
        { requireEnabledTree: true },
      );
    }
    case "status":
      return yield* setStatus(
        store,
        callerId,
        yield* needs(input.id, "status needs id."),
        yield* needs(input.status, "status needs status."),
      );
    case "front":
      return yield* setFront(
        store,
        callerId,
        yield* needs(input.id, "front needs id."),
        yield* needs(input.front, "front needs front (or null to clear it)."),
        { requireEnabledTree: true },
      );
    case "assign": {
      const id = yield* needs(input.id, "assign needs id.");
      const owner = yield* needs(input.owner, "assign needs owner (or null to clear it).");
      return yield* assignTodo(
        store,
        callerId,
        id,
        owner === null ? null : yield* resolveOwner(callerId, owner),
      );
    }
    case "log":
      return yield* logTodo(
        store,
        callerId,
        yield* needs(input.id, "log needs id."),
        yield* needs(input.line, "log needs line."),
      );
    case "ack_handed_up": {
      if (input.id !== undefined && input.ids !== undefined) {
        return yield* invalid("ack_handed_up takes ids or id, not both.");
      }
      const selection = input.ids ?? (input.id !== undefined ? [input.id] : undefined);
      yield* ackHandedUp(store, callerId, selection);
      return undefined;
    }
    case "list":
      return undefined;
  }
});

const handle = Effect.fn("orchestration.todos")(
  function* (input: TodosToolInput) {
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const caller = yield* requireMember(scope, "t3_todos");
    const store = yield* OrchStore;
    const callerId = caller.thread.threadId;
    let target = callerId;
    let changed: TodoRow | undefined;
    if (input.action === "list") {
      if (input.threadId !== undefined && input.threadId !== callerId) {
        if (!(yield* isDescendant(callerId, input.threadId))) {
          return yield* invalid("threadId must be this thread or one of its descendants.");
        }
        target = input.threadId;
      }
    } else {
      if (input.threadId !== undefined && input.threadId !== callerId) {
        return yield* invalid("Writes go to your own list; threadId is for list only.");
      }
      changed = yield* write(callerId, input);
      if (changed !== undefined) yield* afterAgentWrite(store, callerId, [changed.id]);
    }
    const rows = yield* store.todos.list(target);
    const recheck = recheckSet(yield* store.todos.openFlags([target]));
    const live = yield* readLive(ThreadId.make(target));
    const open = openCountOf(rows, live);
    if (changed !== undefined) {
      return {
        changed: todoView(changed, recheck),
        open,
      } satisfies TodosToolResult;
    }
    return {
      items: rows.map((row) => todoView(row, recheck)),
      open,
    } satisfies TodosToolResult;
  },
  Effect.catchTags({
    TodoNotFound: (error) => Effect.fail(invalid(`No todo "${error.todoId}".`)),
    TodoInvalid: (error) => Effect.fail(invalid(error.message)),
    TodoLimit: (error) =>
      Effect.fail(
        invalid(
          error.what === "fronts"
            ? `This thread already has ${error.limit} open fronts; clear one first.`
            : `This thread already has ${error.limit} open todos; close one first.`,
        ),
      ),
  }),
  Effect.mapError((error) =>
    isFailure(error)
      ? error
      : new OrchestratorMcpFailure({ code: "orchestration_error", message: String(error.message) }),
  ),
);

export const todosHandlersLayer = McpToolAccess.toLayer(TodosToolkit, {
  t3_todos: McpToolAccess.either(
    (input: TodosToolInput) => input.action === "list",
    McpToolAccess.readsAsCaller(handle),
    McpToolAccess.actsAsCaller(handle),
  ),
});
