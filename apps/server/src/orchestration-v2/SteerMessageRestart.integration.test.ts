import type { SDKMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ClaudeSettings,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  ProjectId,
  ProviderInstanceId,
  type RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ClaudeAdapterV2 from "./Adapters/ClaudeAdapterV2.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import { userFacingDispatchErrorMessage } from "./UserFacingErrors.ts";

const sessionId = "steer-restart-session";
const settings = Schema.decodeSync(ClaudeSettings)({});
const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};
const dropNotice = "Steer delivery not confirmed";

function frame(value: unknown): SDKMessage {
  return value as SDKMessage;
}

const cases = [
  "restarts one unread steer",
  "restarts the later of two unread steers",
  "carries an unread steer past a composer restart",
  "refuses a steer the agent read",
  "refuses a steer Stop dropped",
  "refuses a steer Stop reached before dropping it",
  "refuses a turn's own message",
  "restarts past a sibling steer it can't carry",
  "ignores a repeated restart",
  "ignores a steer whose turn ended",
  "refuses an automatic delivery",
  "refuses to interrupt a compaction",
  "keeps a delegated wake through a steer restart",
  "keeps a delegated wake through a composer restart",
  "sends a composer restart into the turn when Claude can send it now",
  "restarts for a command even when Claude can send it now",
  "delivers the later unread steer now when Claude can",
  "restarts when an unread steer has not reached the live turn yet",
  "spares background work Claude still runs when a restart settles",
  "spares background work reported only with includeSubagents on restart settle",
  "settles background work Claude no longer runs when a restart settles",
] as const;

const sendsNow = new Set<(typeof cases)[number]>([
  "sends a composer restart into the turn when Claude can send it now",
  "restarts for a command even when Claude can send it now",
  "delivers the later unread steer now when Claude can",
  "restarts when an unread steer has not reached the live turn yet",
]);

it.effect.each(cases)("steer-message.restart %s", (testCase) =>
  Effect.gen(function* () {
    const name = `steer-restart-${cases.indexOf(testCase)}`;
    const cwd = yield* checkpointWorkspace(name);
    const processes: Array<Queue.Queue<SDKMessage, Cause.Done>> = [];
    const offers: SDKUserMessage[] = [];
    const sentNow: Array<string | undefined> = [];
    let interrupts = 0;
    const adapter = yield* ClaudeAdapterV2.makeClaudeAdapterV2({
      instanceId: modelSelection.instanceId,
      settings,
      environment: {},
      attachmentsDir: cwd,
      fileSystem: yield* FileSystem.FileSystem,
      path: yield* Path.Path,
      random: yield* SecureRandom.SecureRandom,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
      queryRunner: {
        allocateSessionId: Effect.succeed(sessionId),
        open: () =>
          Effect.gen(function* () {
            const sdkMessages = yield* Queue.unbounded<SDKMessage, Cause.Done>();
            processes.push(sdkMessages);
            return {
              messages: Stream.fromQueue(sdkMessages),
              offer: (message: SDKUserMessage) => Effect.sync(() => void offers.push(message)),
              setModel: () => Effect.void,
              applyFlagSettings: () => Effect.void,
              setPermissionMode: () => Effect.void,
              renameSession: () => Effect.void,
              backgroundTasks: () => Effect.succeed(false),
              mcpServerStatus: Effect.succeed([]),
              readMcpResource: () => Effect.die("unexpected MCP resource read"),
              callMcpTool: () => Effect.die("unexpected MCP tool call"),
              mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
              mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
              reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
              listPermissionRules: Effect.die("unexpected permission rules read"),
              stopTask: () => Effect.void,
              sendNow: (uuid: string) => Effect.sync(() => void sentNow.push(uuid)),
              interrupt: Effect.suspend(() => {
                interrupts += 1;
                return Queue.shutdown(sdkMessages);
              }),
              close: Queue.shutdown(sdkMessages),
            };
          }),
        forkSession: () => Effect.die("unused"),
        subagentLaunchToolUseId: () => Effect.succeed(null),
        subagentModel: () => Effect.succeed(null),
        assertComplete: Effect.void,
      },
    });
    const probeRequiresSubagents =
      testCase === "spares background work reported only with includeSubagents on restart settle";
    const testedAdapter: typeof adapter = probeRequiresSubagents
      ? {
          ...adapter,
          openSession: (input) =>
            adapter.openSession(input).pipe(
              Effect.map((runtime) => ({
                ...runtime,
                hasPendingBackgroundWorkForThread: (providerThread, options) =>
                  options?.includeSubagents === true
                    ? (runtime.hasPendingBackgroundWorkForThread?.(providerThread, options) ??
                      Effect.succeed(false))
                    : Effect.succeed(false),
              })),
            ),
        }
      : adapter;
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = ThreadId.make(`thread:${name}`);
      const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
        orchestrator.streamDomainEvents.pipe(
          Stream.filter(predicate),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      const steerItemPending = (messageId: MessageId) =>
        watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === messageId &&
            event.payload.status === "pending",
        );
      const send = (
        id: string,
        dispatchMode:
          | { readonly type: "start_immediately" | "queue_after_active" }
          | { readonly type: "steer_active" | "restart_active"; readonly targetRunId: RunId },
        text = `Message ${id}`,
      ) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(id),
          text,
          attachments: [],
          dispatchMode,
          ...(dispatchMode.type === "restart_active" ? { deliveryIntent: "restart" as const } : {}),
          createdBy: "user",
          creationSource: "web",
        });
      const restart = (id: string, messageId: string) =>
        orchestrator.dispatch({
          type: "steer-message.restart",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(messageId),
        });
      const refusal = (id: string, messageId: string) =>
        restart(id, messageId).pipe(
          Effect.flip,
          Effect.map((error) => userFacingDispatchErrorMessage(error)),
        );
      const projection = orchestrator.getThreadProjection(threadId);
      const queuedOrder = Effect.map(projection, (current) =>
        current.runs
          .filter((run) => run.status === "queued")
          .toSorted(
            (left, right) =>
              (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
          )
          .map((run) => [run.userMessageId, run.queueHeld === true] as const),
      );
      const userItem = (messageId: string) =>
        Effect.map(projection, (current) =>
          current.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === MessageId.make(messageId),
          ),
        );
      const dropNotices = Effect.map(projection, (current) =>
        current.turnItems.filter(
          (item) => item.type === "system_notice" && item.title === dropNotice,
        ),
      );
      const offeredText = (offer: SDKUserMessage | undefined) =>
        JSON.stringify(offer?.message.content ?? null);

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId: ProjectId.make(`project:${name}`),
        title: "Steer restart",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
      const running = yield* watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      yield* send("first", { type: "start_immediately" });
      yield* worker.drain();
      yield* Fiber.join(running);
      const parent = (yield* projection).runs[0]!;
      if (sendsNow.has(testCase)) {
        const advertised = yield* watch(
          (event) =>
            event.type === "provider-session.updated" &&
            event.payload.capabilities.turns.supportsUrgentSteer === true,
        );
        yield* Queue.offer(
          processes.at(-1)!,
          frame({
            type: "system",
            subtype: "init",
            uuid: "init-send-now",
            session_id: sessionId,
            capabilities: ["interrupt_send_now_v1"],
          }),
        );
        yield* Fiber.join(advertised);
      }
      yield* send("before", { type: "queue_after_active" });
      const steerA = yield* steerItemPending(MessageId.make("steerA"));
      yield* send("steerA", { type: "steer_active", targetRunId: parent.id });
      yield* worker.drain();
      yield* Fiber.join(steerA);

      // Lets the old run end, then the next queued run reach Claude.
      const runNext = (messageId: string) =>
        Effect.gen(function* () {
          const starting = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.userMessageId === MessageId.make(messageId) &&
              event.payload.status === "starting",
          );
          yield* worker.drain();
          yield* Fiber.join(starting);
          yield* worker.drain();
        });

      if (testCase === "restarts one unread steer") {
        const before = yield* userItem("steerA");
        yield* restart("restart", "steerA");
        const after = yield* userItem("steerA");
        const current = yield* projection;
        const steerRun = current.runs.find(
          (run) => run.userMessageId === MessageId.make("steerA"),
        )!;
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("steerA"), false],
          [MessageId.make("before"), false],
        ]);
        assert.equal(after?.id, before?.id);
        assert.equal(after?.runId, steerRun.id);
        assert.equal(after?.type === "user_message" ? after.inputIntent : null, "queued_turn");
        assert.isTrue(
          current.turnItems.some(
            (item) => item.type === "run_interrupt_request" && item.runId === parent.id,
          ),
        );
        yield* runNext("steerA");
        assert.equal(interrupts, 1);
        assert.include(offeredText(offers.at(-1)), "Message steerA");
        const message = (yield* projection).messages.find(
          (candidate) => candidate.id === MessageId.make("steerA"),
        );
        assert.equal(message?.text, "Message steerA");
        assert.deepEqual(message?.attachments, []);
        assert.lengthOf(yield* dropNotices, 0);
        return;
      }

      const sendSteerB = Effect.gen(function* () {
        const steerB = yield* steerItemPending(MessageId.make("steerB"));
        yield* send("steerB", { type: "steer_active", targetRunId: parent.id });
        yield* worker.drain();
        yield* Fiber.join(steerB);
      });

      if (testCase === "restarts the later of two unread steers") {
        yield* sendSteerB;
        yield* restart("restart", "steerB");
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("steerB"), false],
          [MessageId.make("steerA"), false],
          [MessageId.make("before"), false],
        ]);
        yield* runNext("steerB");
        assert.include(offeredText(offers.at(-1)), "Message steerB");
        const steerA = yield* userItem("steerA");
        assert.equal(steerA?.status, "pending");
        assert.equal(steerA?.type === "user_message" ? steerA.inputIntent : null, "queued_turn");
        assert.notEqual((yield* userItem("steerB"))?.status, "cancelled");
        assert.lengthOf(yield* dropNotices, 0);
        return;
      }

      if (testCase === "carries an unread steer past a composer restart") {
        yield* sendSteerB;
        yield* send("instead", { type: "restart_active", targetRunId: parent.id });
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("instead"), false],
          [MessageId.make("steerA"), false],
          [MessageId.make("steerB"), false],
          [MessageId.make("before"), false],
        ]);
        yield* runNext("instead");
        assert.include(offeredText(offers.at(-1)), "Message instead");
        assert.equal((yield* userItem("steerA"))?.status, "pending");
        assert.lengthOf(yield* dropNotices, 0);
        return;
      }

      if (testCase === "refuses a steer the agent read") {
        yield* Queue.offer(
          processes.at(-1)!,
          frame({
            type: "command_lifecycle",
            command_uuid: offers[1]!.uuid,
            state: "started",
            uuid: `started-${offers[1]!.uuid}`,
            session_id: sessionId,
          }),
        );
        const read = yield* watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === MessageId.make("steerA") &&
            event.payload.status === "completed",
        );
        yield* Fiber.join(read);
        assert.equal(yield* refusal("restart", "steerA"), "The agent already read this steer.");
        return;
      }

      if (testCase === "refuses a steer Stop dropped") {
        // Claude dropping the steer leaves it to the orchestrator, which Stop still makes drop it.
        yield* Queue.offer(
          processes.at(-1)!,
          frame({
            type: "command_lifecycle",
            command_uuid: offers[1]!.uuid,
            state: "cancelled",
            uuid: `cancelled-${offers[1]!.uuid}`,
            session_id: sessionId,
          }),
        );
        const dropped = yield* watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === MessageId.make("steerA") &&
            event.payload.status === "cancelled",
        );
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop"),
          threadId,
        });
        yield* worker.drain();
        yield* Fiber.join(dropped);
        assert.isAbove((yield* dropNotices).length, 0);
        assert.equal(yield* refusal("restart", "steerA"), "Stop dropped this steer. Resend it.");
        return;
      }

      if (testCase === "ignores a repeated restart") {
        yield* restart("restart", "steerA");
        const once = yield* projection;
        yield* restart("restart-again", "steerA");
        const twice = yield* projection;
        assert.deepEqual(
          twice.runs.map((run) => [run.id, run.status, run.queuePosition]),
          once.runs.map((run) => [run.id, run.status, run.queuePosition]),
        );
        assert.equal(
          twice.turnItems.filter((item) => item.type === "run_interrupt_request").length,
          1,
        );
        return;
      }

      if (testCase === "ignores a steer whose turn ended") {
        const requeued = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.userMessageId === MessageId.make("steerA") &&
            event.payload.status === "queued",
        );
        yield* Queue.shutdown(processes.at(-1)!);
        yield* Fiber.join(requeued);
        yield* worker.drain();
        const ended = yield* projection;
        yield* restart("restart", "steerA");
        const after = yield* projection;
        assert.deepEqual(
          after.runs.map((run) => [run.id, run.status, run.queuePosition]),
          ended.runs.map((run) => [run.id, run.status, run.queuePosition]),
        );
        assert.equal(interrupts, 0);
        return;
      }

      const now = yield* DateTime.now;
      const writeFixture = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
        Effect.gen(function* () {
          yield* (yield* EventSink.EventSinkV2).write({
            commandId: CommandId.make(`command:fixture:${name}`),
            events,
          });
        });
      // A non-terminal status other than running, so no run-end reaction requeues the steer.
      const parentWaits = Effect.gen(function* () {
        const run = (yield* projection).runs.find((candidate) => candidate.id === parent.id)!;
        yield* writeFixture([
          {
            id: EventId.make("fixture-parent-waits"),
            type: "run.updated",
            threadId,
            runId: run.id,
            ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
            providerInstanceId: run.providerInstanceId,
            occurredAt: now,
            payload: { ...run, status: "waiting" },
          },
        ]);
      });

      if (
        testCase === "keeps a delegated wake through a steer restart" ||
        testCase === "keeps a delegated wake through a composer restart"
      ) {
        const run = (yield* projection).runs.find((candidate) => candidate.id === parent.id)!;
        const driver = (yield* projection).providerThreads[0]!.driver;
        const wakeId = MessageId.make("wake");
        const task = (id: string, status: "running" | "completed") => ({
          id: NodeId.make(id),
          threadId,
          runId: parent.id,
          parentNodeId: parent.rootNodeId!,
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId: parent.providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: `Run ${id}`,
          title: id,
          model: null,
          completionWake: "always" as const,
          ...(status === "completed"
            ? { completionDelivery: { state: "claimed" as const, observedByRunId: null } }
            : {}),
          status,
          result: status === "completed" ? "done" : null,
          startedAt: now,
          completedAt: status === "completed" ? now : null,
          updatedAt: now,
        });
        const finished = task("task:finished", "completed");
        const runningTask = task("task:running", "running");
        const runningSubagentItemId = TurnItemId.make("item:task:running");
        yield* writeFixture([
          {
            id: EventId.make("fixture-delegated-cohort"),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: {
              ...run,
              delegatedCompletion: {
                disposition: "open",
                nextGeneration: 2,
                delivery: { generation: 1, messageId: wakeId, taskIds: [finished.id] },
              },
            },
          },
          ...[finished, runningTask].map((payload) => ({
            id: EventId.make(`fixture-${payload.id}`),
            type: "subagent.updated" as const,
            threadId,
            runId: parent.id,
            nodeId: payload.id,
            occurredAt: now,
            payload,
          })),
          {
            id: EventId.make("fixture-item-task-running"),
            type: "turn-item.updated" as const,
            threadId,
            runId: parent.id,
            nodeId: runningTask.id,
            occurredAt: now,
            payload: {
              id: runningSubagentItemId,
              threadId,
              runId: parent.id,
              nodeId: runningTask.id,
              providerThreadId: parent.providerThreadId,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 99,
              status: "running" as const,
              title: runningTask.title,
              startedAt: now,
              completedAt: null,
              updatedAt: now,
              type: "subagent" as const,
              subagentId: runningTask.id,
              origin: "app_owned" as const,
              driver,
              providerInstanceId: parent.providerInstanceId,
              childThreadId: null,
              prompt: runningTask.prompt,
              result: null,
            },
          },
        ]);
        if (testCase === "keeps a delegated wake through a steer restart") {
          yield* restart("restart", "steerA");
          yield* runNext("steerA");
        } else {
          yield* send("instead", { type: "restart_active", targetRunId: parent.id });
          yield* runNext("instead");
        }
        assert.equal(interrupts, 1);
        const restarted = yield* projection;
        assert.equal(
          restarted.runs.find((candidate) => candidate.id === parent.id)?.status,
          "interrupted",
        );
        assert.deepEqual(
          restarted.runs.find((candidate) => candidate.id === parent.id)?.delegatedCompletion,
          {
            disposition: "open",
            nextGeneration: 2,
            delivery: { generation: 1, messageId: wakeId, taskIds: [finished.id] },
          },
        );
        assert.equal(
          restarted.subagents.find((candidate) => candidate.id === NodeId.make("task:running"))
            ?.status,
          "running",
        );
        assert.equal(
          restarted.turnItems.find((candidate) => candidate.id === runningSubagentItemId)?.status,
          "running",
        );
        // The finished task's queued wake still reaches the parent thread.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("wake"),
          threadId,
          messageId: wakeId,
          text: "",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: { parentRunId: parent.id, generation: 1, taskIds: [finished.id] },
        });
        assert.isTrue(
          (yield* projection).runs.some((candidate) => candidate.userMessageId === wakeId),
        );
        return;
      }

      if (testCase === "sends a composer restart into the turn when Claude can send it now") {
        yield* send("instead", { type: "restart_active", targetRunId: parent.id });
        yield* worker.drain();
        assert.deepEqual(yield* queuedOrder, [[MessageId.make("before"), false]]);
        assert.include(offeredText(offers.at(-1)), "Message instead");
        assert.deepEqual(sentNow, [offers.at(-1)?.uuid]);
        const instead = yield* userItem("instead");
        assert.equal(instead?.runId, parent.id);
        assert.equal(instead?.type === "user_message" ? instead.inputIntent : null, "steer");
        assert.isFalse(
          (yield* projection).turnItems.some((item) => item.type === "run_interrupt_request"),
        );
        assert.equal(interrupts, 0);
        return;
      }

      if (testCase === "restarts for a command even when Claude can send it now") {
        yield* send("command", { type: "restart_active", targetRunId: parent.id }, "/review");
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("command"), false],
          [MessageId.make("steerA"), false],
          [MessageId.make("before"), false],
        ]);
        yield* runNext("command");
        assert.equal(interrupts, 1);
        assert.deepEqual(sentNow, []);
        return;
      }

      if (testCase === "delivers the later unread steer now when Claude can") {
        yield* sendSteerB;
        yield* restart("restart", "steerB");
        yield* worker.drain();
        assert.deepEqual(sentNow, [offers[2]?.uuid]);
        assert.deepEqual(yield* queuedOrder, [[MessageId.make("before"), false]]);
        // Claude still holds both steers, in the order they were sent.
        for (const id of ["steerA", "steerB"]) {
          const item = yield* userItem(id);
          assert.equal(item?.status, "pending");
          assert.equal(item?.type === "user_message" ? item.inputIntent : null, "steer");
        }
        assert.deepEqual(
          offers.slice(1).map((offer) => offeredText(offer).includes("Message steerA")),
          [true, false],
        );
        assert.equal(interrupts, 0);
        return;
      }

      if (testCase === "restarts when an unread steer has not reached the live turn yet") {
        // Inject a pending steer message + item that has no provider-turn.steer effect on the active turn.
        const current = yield* projection;
        const steerAMessage = current.messages.find(
          (message) => message.id === MessageId.make("steerA"),
        )!;
        const steerAItem = (yield* userItem("steerA"))!;
        const unsentId = MessageId.make("steerUnsent");
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        yield* writeFixture([
          {
            id: EventId.make("fixture-unsent-steer-msg"),
            type: "message.updated" as const,
            threadId,
            runId: parent.id,
            occurredAt: now,
            payload: {
              ...steerAMessage,
              id: unsentId,
              text: "Message steerUnsent",
            },
          },
          {
            id: EventId.make("fixture-unsent-steer-item"),
            type: "turn-item.updated" as const,
            threadId,
            runId: parent.id,
            occurredAt: now,
            payload: {
              ...steerAItem,
              id: idAllocator.derive.userTurnItem({ messageId: unsentId }),
              ordinal: steerAItem.ordinal + 1,
              status: "pending" as const,
              ...(steerAItem.type === "user_message"
                ? {
                    messageId: unsentId,
                    text: "Message steerUnsent",
                    inputIntent: "steer" as const,
                  }
                : {}),
            },
          },
        ]);
        yield* restart("restart", "steerUnsent");
        assert.deepEqual(sentNow, []);
        yield* runNext("steerUnsent");
        assert.equal(interrupts, 1);
        assert.include(offeredText(offers.at(-1)), "Message steerUnsent");
        return;
      }

      if (
        testCase === "spares background work Claude still runs when a restart settles" ||
        testCase ===
          "spares background work reported only with includeSubagents on restart settle" ||
        testCase === "settles background work Claude no longer runs when a restart settles"
      ) {
        const stillRuns =
          testCase !== "settles background work Claude no longer runs when a restart settles";
        if (stillRuns) {
          const listed = yield* watch(
            (event) =>
              event.type === "provider-thread.updated" &&
              (event.payload.pendingBackgroundTasks?.length ?? 0) > 0,
          );
          yield* Queue.offer(
            processes.at(-1)!,
            frame({
              type: "system",
              subtype: "task_started",
              task_id: "task-dev-server",
              tool_use_id: "toolu-dev-server",
              description: "Dev server",
              is_backgrounded: true,
              task_type: "local_bash",
              uuid: "task-started-dev-server",
              session_id: sessionId,
            }),
          );
          yield* Fiber.join(listed);
        }
        const turn = (yield* projection).providerTurns.find(
          (candidate) => candidate.status === "running",
        )!;
        const driver = (yield* projection).providerThreads[0]!.driver;
        const command = (id: string, nativeId: string, ordinal: number) => ({
          id: EventId.make(`fixture-${id}`),
          type: "turn-item.updated" as const,
          threadId,
          runId: parent.id,
          occurredAt: now,
          payload: {
            id: TurnItemId.make(id),
            threadId,
            runId: parent.id,
            nodeId: parent.rootNodeId,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            nativeItemRef: { driver, nativeId, strength: "strong" as const },
            parentItemId: null,
            ordinal,
            status: "running" as const,
            title: null,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "command_execution" as const,
            input: id,
          },
        });
        yield* writeFixture([
          // Claude Bash turn items carry tool_use_id while pendingBackgroundTasks keys by task_id.
          command("item:dev-server", "toolu-dev-server", 100),
          command("item:build", "toolu-build", 101),
        ]);
        yield* orchestrator.dispatch({
          type: "thread.background-work.settle",
          commandId: CommandId.make("restart-settle"),
          threadId,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          restart: true,
        });
        const settled = yield* projection;
        const statusOf = (id: string) =>
          settled.turnItems.find((item) => item.id === TurnItemId.make(id))?.status;
        // Only work the live provider still lists survives; the stopped turn's other work ended.
        assert.equal(statusOf("item:dev-server"), stillRuns ? "running" : "interrupted");
        assert.equal(statusOf("item:build"), "interrupted");
        return;
      }

      if (testCase === "refuses a steer Stop reached before dropping it") {
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop"),
          threadId,
        });
        yield* parentWaits;
        assert.equal((yield* userItem("steerA"))?.status, "pending");
        assert.equal(yield* refusal("restart", "steerA"), "Stop dropped this steer. Resend it.");
        assert.equal(interrupts, 0);
        return;
      }

      if (testCase === "refuses a turn's own message") {
        const item = (yield* userItem(parent.userMessageId))!;
        assert.equal(item.type === "user_message" ? item.inputIntent : null, "turn_start");
        yield* writeFixture([
          {
            id: EventId.make("fixture-turn-start-pending"),
            type: "turn-item.updated",
            threadId,
            runId: parent.id,
            ...(item.nodeId === null ? {} : { nodeId: item.nodeId }),
            providerInstanceId: parent.providerInstanceId,
            occurredAt: now,
            payload: { ...item, status: "pending" },
          },
        ]);
        yield* parentWaits;
        assert.equal(
          yield* refusal("restart", parent.userMessageId),
          "Only an unread steer can interrupt its turn.",
        );
        assert.equal(interrupts, 0);
        return;
      }

      if (testCase === "restarts past a sibling steer it can't carry") {
        yield* sendSteerB;
        const steerAMessage = (yield* projection).messages.find(
          (message) => message.id === MessageId.make("steerA"),
        )!;
        yield* writeFixture([
          {
            id: EventId.make("fixture-oversized-steer"),
            type: "message.updated",
            threadId,
            runId: parent.id,
            occurredAt: now,
            payload: { ...steerAMessage, text: "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS + 1) },
          },
        ]);
        yield* restart("restart", "steerB");
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("steerB"), false],
          [MessageId.make("before"), false],
        ]);
        const steerA = yield* userItem("steerA");
        assert.equal(steerA?.status, "pending");
        assert.equal(steerA?.type === "user_message" ? steerA.inputIntent : null, "steer");
        yield* runNext("steerB");
        assert.equal(interrupts, 1);
        assert.include(offeredText(offers.at(-1)), "Message steerB");
        return;
      }

      // Fixtures for the guards no client flow reaches while a Claude turn runs.
      const current = yield* projection;
      const steerMessage = current.messages.find(
        (message) => message.id === MessageId.make("steerA"),
      )!;
      const parentMessage = current.messages.find(
        (message) => message.id === parent.userMessageId,
      )!;
      yield* writeFixture([
        testCase === "refuses an automatic delivery"
          ? {
              id: EventId.make("fixture-notification"),
              type: "message.updated" as const,
              threadId,
              runId: parent.id,
              occurredAt: now,
              payload: {
                ...steerMessage,
                notification: {
                  source: { kind: "system" as const },
                  outcome: "updated" as const,
                  summary: "Automatic",
                },
              },
            }
          : {
              id: EventId.make("fixture-compact"),
              type: "message.updated" as const,
              threadId,
              runId: parent.id,
              occurredAt: now,
              payload: { ...parentMessage, text: "/compact" },
            },
      ]);
      assert.equal(
        yield* refusal("restart", "steerA"),
        testCase === "refuses an automatic delivery"
          ? "Automatic deliveries can't interrupt the turn."
          : "Wait for context compaction to finish before interrupting the thread.",
      );
      assert.equal(interrupts, 0);
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name },
          ProviderAdapterRegistry.layerSingle(testedAdapter),
          { runEffectWorker: false },
        ),
      ),
    );
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        IdAllocator.layer,
        McpProviderSessions.layer,
        NodeServices.layer,
        NodeCrypto.layer,
      ),
    ),
  ),
);
