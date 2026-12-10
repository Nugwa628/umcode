import {
  AVAILABLE_CONNECTION_STATE,
  EnvironmentRegistry,
  EnvironmentSupervisor,
  PrimaryConnectionTarget,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "@t3tools/client-runtime/connection";
import {
  EnvironmentRpcSubscriptionObserver,
  scopeRequiredError,
  type EnvironmentRpcSubscriptionObservation,
  type RpcSession,
} from "@t3tools/client-runtime/rpc";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import {
  FORK_ORCH_WS_METHODS,
  ForkOrchStreamError,
  type ForkOrchStreamItem,
  type ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import { describe, expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";
import * as RpcClientError from "effect/rpc/RpcClientError";

import {
  ForkStreamNotBound,
  makeForkOrchTransport,
  type MakeForkOrchTransportOptions,
} from "./opsTransport";

const CONNECTED: SupervisorConnectionState = {
  ...AVAILABLE_CONNECTION_STATE,
  desired: true,
  network: "online",
  phase: "connected",
  attempt: 1,
  generation: 1,
};

const ENV_A = EnvironmentId.make("env-a");
const ENV_B = EnvironmentId.make("env-b");
const makeInput = (afterRev?: number): ForkOrchSubscribeInput => ({
  roots: [
    {
      threadId: ThreadId.make("thread:viewer"),
      interests: ["plan"],
      ...(afterRev === undefined ? {} : { afterRev }),
    },
  ],
  modes: false,
});
const ITEM: ForkOrchStreamItem = {
  _tag: "bound",
  threadId: ThreadId.make("thread:viewer"),
  rootThreadId: ThreadId.make("thread:root"),
};

type FakeClient = {
  readonly calls: Array<ForkOrchSubscribeInput>;
  readonly session: RpcSession;
};

const fakeSession = (open: (input: ForkOrchSubscribeInput) => Stream.Stream<unknown, unknown>) => {
  const calls: Array<ForkOrchSubscribeInput> = [];
  const session = {
    client: {
      [FORK_ORCH_WS_METHODS.subscribe]: (input: ForkOrchSubscribeInput) => {
        calls.push(input);
        return open(input);
      },
    },
  } as unknown as RpcSession;
  return { calls, session } satisfies FakeClient;
};

const fakeConnection = Effect.fn(function* (
  environments: ReadonlyArray<readonly [EnvironmentId, Option.Option<RpcSession>]>,
  options?: MakeForkOrchTransportOptions,
) {
  const supervisors = new Map<
    EnvironmentId,
    ReturnType<typeof EnvironmentSupervisor.EnvironmentSupervisor.of>
  >();
  for (const [environmentId, session] of environments) {
    supervisors.set(
      environmentId,
      EnvironmentSupervisor.EnvironmentSupervisor.of({
        target: new PrimaryConnectionTarget({
          environmentId,
          label: environmentId,
          httpBaseUrl: "https://environment.example.test",
          wsBaseUrl: "wss://environment.example.test",
        }),
        state: yield* SubscriptionRef.make(CONNECTED),
        session: yield* SubscriptionRef.make(session),
        prepared: yield* SubscriptionRef.make(Option.none<PreparedConnection>()),
        connect: Effect.void,
        disconnect: Effect.void,
        retryNow: Effect.void,
      }),
    );
  }
  const registry = EnvironmentRegistry.EnvironmentRegistry.of({
    followStream: (environmentId, stream) => {
      const supervisor = supervisors.get(environmentId);
      return supervisor === undefined
        ? Stream.empty
        : Stream.provideService(stream, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
    },
  } as EnvironmentRegistry.EnvironmentRegistry["Service"]);
  return {
    supervisors,
    transport: makeForkOrchTransport(
      Effect.succeed(Context.make(EnvironmentRegistry.EnvironmentRegistry, registry)),
      options,
    ),
  };
});

const lostTransport = () =>
  new RpcClientError.RpcClientError({
    reason: new RpcClientError.RpcClientDefect({ message: "socket closed", cause: undefined }),
  });

describe("forkOrchTransport", () => {
  it.effect(
    "subscribes via subscribeDynamicWithInput, tags items with their input, and registers the subscription observer",
    () =>
      Effect.gen(function* () {
        const observed: Array<EnvironmentRpcSubscriptionObservation> = [];
        let closedObservations = 0;
        const items = yield* Queue.unbounded<ForkOrchStreamItem>();
        const a = fakeSession(() => Stream.fromQueue(items));
        const { transport } = yield* fakeConnection([[ENV_A, Option.some(a.session)]]);
        const built: Array<ForkOrchSubscribeInput> = [];
        const received = yield* transport(ENV_A, {
          buildInput: () => {
            const input = makeInput(7);
            built.push(input);
            return input;
          },
          resubscribe: Stream.never,
        }).pipe(
          Stream.take(2),
          Stream.runCollect,
          Effect.provideService(EnvironmentRpcSubscriptionObserver, {
            observe: (observation) =>
              Effect.sync(() => {
                observed.push(observation);
                return Effect.sync(() => {
                  closedObservations += 1;
                });
              }),
          }),
          Effect.forkChild,
        );
        const second = { ...ITEM, threadId: ThreadId.make("thread:other") };
        yield* Queue.offer(items, ITEM);
        yield* Queue.offer(items, second);
        const out = yield* Fiber.join(received);
        expect(out).toHaveLength(2);
        expect(out[0]![0]).toBe(built[0]);
        expect(out[0]![1]).toEqual(ITEM);
        expect(out[1]![0]).toBe(built[0]);
        expect(out[1]![1]).toEqual(second);
        expect(observed).toEqual([
          {
            environmentId: ENV_A,
            method: FORK_ORCH_WS_METHODS.subscribe,
            input: built[0],
          },
        ]);
        expect(closedObservations).toBe(1);
      }),
  );

  it.effect("routes an environment id to that environment's connection", () =>
    Effect.gen(function* () {
      const a = fakeSession(() => Stream.make(ITEM));
      const b = fakeSession(() => Stream.make(ITEM));
      const { transport } = yield* fakeConnection([
        [ENV_A, Option.some(a.session)],
        [ENV_B, Option.some(b.session)],
      ]);
      const input = makeInput(3);
      const out = yield* transport(ENV_B, {
        buildInput: () => input,
        resubscribe: Stream.never,
      }).pipe(Stream.take(1), Stream.runCollect);
      expect(out).toEqual([[input, ITEM]]);
      expect(a.calls).toEqual([]);
      expect(b.calls).toEqual([input]);
    }),
  );

  it.effect(
    "calls buildInput fresh on resubscribe and on session replacement, tagging each attempt's items",
    () =>
      Effect.gen(function* () {
        const queues: Array<Queue.Queue<ForkOrchStreamItem>> = [];
        const opened = yield* Queue.unbounded<number>();
        const open = () =>
          Stream.unwrap(
            Effect.gen(function* () {
              const queue = yield* Queue.unbounded<ForkOrchStreamItem>();
              const index = queues.push(queue) - 1;
              yield* Queue.offer(opened, index);
              return Stream.fromQueue(queue);
            }),
          );
        const first = fakeSession(open);
        const second = fakeSession(open);
        const { transport, supervisors } = yield* fakeConnection([
          [ENV_A, Option.some(first.session)],
        ]);
        const resubscribes = yield* Queue.unbounded<void>();
        const received =
          yield* Queue.unbounded<readonly [ForkOrchSubscribeInput, ForkOrchStreamItem]>();
        let rev = 1;
        const built: Array<ForkOrchSubscribeInput> = [];
        const fiber = yield* transport(ENV_A, {
          buildInput: () => {
            const input = makeInput(rev);
            rev += 1;
            built.push(input);
            return input;
          },
          resubscribe: Stream.fromQueue(resubscribes),
        }).pipe(
          Stream.take(3),
          Stream.tap((entry) => Queue.offer(received, entry)),
          Stream.runDrain,
          Effect.forkChild,
        );

        expect(yield* Queue.take(opened)).toBe(0);
        yield* Queue.offer(queues[0]!, ITEM);
        const firstOut = yield* Queue.take(received);

        yield* Queue.offer(resubscribes, undefined);
        expect(yield* Queue.take(opened)).toBe(1);
        const secondItem: ForkOrchStreamItem = {
          ...ITEM,
          threadId: ThreadId.make("thread:second"),
        };
        yield* Queue.offer(queues[1]!, secondItem);
        const secondOut = yield* Queue.take(received);

        yield* SubscriptionRef.set(supervisors.get(ENV_A)!.session, Option.some(second.session));
        expect(yield* Queue.take(opened)).toBe(2);
        const thirdItem: ForkOrchStreamItem = { ...ITEM, threadId: ThreadId.make("thread:third") };
        yield* Queue.offer(queues[2]!, thirdItem);
        const thirdOut = yield* Queue.take(received);

        yield* Fiber.join(fiber);
        expect(firstOut[0]).toBe(built[0]);
        expect(firstOut[1]).toEqual(ITEM);
        expect(secondOut[0]).toBe(built[1]);
        expect(secondOut[1]).toEqual(secondItem);
        expect(thirdOut[0]).toBe(built[2]);
        expect(thirdOut[1]).toEqual(thirdItem);
        expect(first.calls.map((c) => c.roots[0]!.afterRev)).toEqual([1, 2]);
        expect(second.calls.map((c) => c.roots[0]!.afterRev)).toEqual([3]);
      }),
  );

  it.effect("treats an unknown-method defect as terminal ForkStreamNotBound", () =>
    Effect.gen(function* () {
      const a = fakeSession(() =>
        Stream.die(`Unknown request tag: ${FORK_ORCH_WS_METHODS.subscribe}`),
      );
      const { transport } = yield* fakeConnection([[ENV_A, Option.some(a.session)]]);
      const exit = yield* Effect.exit(
        Stream.runCollect(
          transport(ENV_A, {
            buildInput: () => makeInput(),
            resubscribe: Stream.never,
          }),
        ),
      );
      expect(Exit.isFailure(exit) && Exit.findErrorOption(exit)).toEqual(
        Option.some(new ForkStreamNotBound()),
      );
      expect(a.calls).toHaveLength(1);
    }),
  );

  it.effect("resubscribes with fresh input after a backoff when the server stream dies", () =>
    Effect.gen(function* () {
      let attempt = 0;
      const attempts = yield* Queue.unbounded<number>();
      const a = fakeSession(() => {
        attempt += 1;
        Queue.offerUnsafe(attempts, attempt);
        return attempt === 1 ? Stream.die(new Error("hub defect")) : Stream.make(ITEM);
      });
      const { transport } = yield* fakeConnection([[ENV_A, Option.some(a.session)]], {
        retryExpectedFailureAfter: "1 second",
      });
      let cursor = 10;
      const fiber = yield* transport(ENV_A, {
        buildInput: () => makeInput(cursor++),
        resubscribe: Stream.never,
      }).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);

      expect(yield* Queue.take(attempts)).toBe(1);
      yield* TestClock.adjust("1 second");
      const out = yield* Fiber.join(fiber);
      expect(out).toHaveLength(1);
      expect(a.calls.map((c) => c.roots[0]!.afterRev)).toEqual([10, 11]);
    }),
  );

  it.effect("retries ForkOrchStreamError and transport failures with fresh input", () =>
    Effect.gen(function* () {
      let attempt = 0;
      const attempts = yield* Queue.unbounded<number>();
      const a = fakeSession(() => {
        attempt += 1;
        Queue.offerUnsafe(attempts, attempt);
        if (attempt === 1) return Stream.fail(new ForkOrchStreamError({ message: "busy" }));
        if (attempt === 2) return Stream.fail(lostTransport());
        return Stream.make(ITEM);
      });
      const { transport } = yield* fakeConnection([[ENV_A, Option.some(a.session)]], {
        retryExpectedFailureAfter: "1 second",
      });
      let cursor = 10;
      const fiber = yield* transport(ENV_A, {
        buildInput: () => makeInput(cursor++),
        resubscribe: Stream.never,
      }).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);

      expect(yield* Queue.take(attempts)).toBe(1);
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.take(attempts)).toBe(2);
      yield* TestClock.adjust("1 second");
      const out = yield* Fiber.join(fiber);
      expect(out).toHaveLength(1);
      expect(a.calls.map((c) => c.roots[0]!.afterRev)).toEqual([10, 11, 12]);
    }),
  );

  it.effect(
    "does not retry an authorization failure and recovers when permission is regained",
    () =>
      Effect.gen(function* () {
        const denied = scopeRequiredError("orchestration:read");
        const permRef = yield* SubscriptionRef.make(false);
        const deniedSeen = yield* Deferred.make<void>();
        let allowed = false;
        const a = fakeSession(() => (allowed ? Stream.make(ITEM) : Stream.fail(denied)));
        const { transport } = yield* fakeConnection([[ENV_A, Option.some(a.session)]], {
          permission: () => SubscriptionRef.changes(permRef),
        });
        let unauthorizedCalls = 0;
        const fiber = yield* transport(ENV_A, {
          buildInput: () => makeInput(),
          resubscribe: Stream.never,
          onUnauthorized: () => {
            unauthorizedCalls += 1;
            Deferred.doneUnsafe(deniedSeen, Exit.void);
          },
        }).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);

        yield* Deferred.await(deniedSeen);
        yield* TestClock.adjust("60 seconds");
        expect(a.calls).toHaveLength(1);
        expect(unauthorizedCalls).toBe(1);
        expect(fiber.pollUnsafe()).toBeUndefined();

        allowed = true;
        yield* SubscriptionRef.set(permRef, true);
        const out = yield* Fiber.join(fiber);
        expect(out).toHaveLength(1);
        expect(out[0]![1]).toEqual(ITEM);
        expect(a.calls).toHaveLength(2);
      }),
  );

  it.effect("recovers from an authorization failure when the session is replaced", () =>
    Effect.gen(function* () {
      const denied = scopeRequiredError("orchestration:read");
      const deniedSeen = yield* Deferred.make<void>();
      const first = fakeSession(() => Stream.fail(denied));
      const second = fakeSession(() => Stream.make(ITEM));
      const { transport, supervisors } = yield* fakeConnection([
        [ENV_A, Option.some(first.session)],
      ]);
      const fiber = yield* transport(ENV_A, {
        buildInput: () => makeInput(),
        resubscribe: Stream.never,
        onUnauthorized: () => {
          Deferred.doneUnsafe(deniedSeen, Exit.void);
        },
      }).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);

      yield* Deferred.await(deniedSeen);
      yield* TestClock.adjust("30 seconds");
      expect(first.calls).toHaveLength(1);

      yield* SubscriptionRef.set(supervisors.get(ENV_A)!.session, Option.some(second.session));
      const out = yield* Fiber.join(fiber);
      expect(out).toHaveLength(1);
      expect(out[0]![1]).toEqual(ITEM);
      expect(second.calls).toHaveLength(1);
    }),
  );

  it.effect("waits for a connection instead of failing, then subscribes", () =>
    Effect.gen(function* () {
      const a = fakeSession(() => Stream.make(ITEM));
      const { transport, supervisors } = yield* fakeConnection([[ENV_A, Option.none()]]);
      const fiber = yield* transport(ENV_A, {
        buildInput: () => makeInput(1),
        resubscribe: Stream.never,
      }).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);
      yield* Effect.yieldNow;
      expect(a.calls).toEqual([]);
      expect(fiber.pollUnsafe()).toBeUndefined();
      yield* SubscriptionRef.set(supervisors.get(ENV_A)!.session, Option.some(a.session));
      const out = yield* Fiber.join(fiber);
      expect(out).toHaveLength(1);
      expect(out[0]![1]).toEqual(ITEM);
      expect(a.calls).toHaveLength(1);
    }),
  );
});
