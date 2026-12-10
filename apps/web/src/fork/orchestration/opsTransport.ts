import { EnvironmentRegistry } from "@t3tools/client-runtime/connection";
import {
  isAuthorizationFailure,
  subscribeDynamicWithInput,
  subscriptionRetryDelay,
  type EnvironmentRpcStreamFailure,
} from "@t3tools/client-runtime/rpc";
import { AuthOrchestrationReadScope, type EnvironmentId } from "@t3tools/contracts";
import {
  FORK_ORCH_WS_METHODS,
  type ForkOrchStreamItem,
  type ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import type * as Cause from "effect/Cause";
import type * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { AtomRegistry } from "effect/reactivity";

import { connectionAtomRuntime } from "../../connection/runtime";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { environmentSession, sessionHasScope } from "../../state/session";

/** The environment has no fork stream (stock or older server, or no connection runtime): terminal, never retried. */
export class ForkStreamNotBound extends Schema.TaggedError<ForkStreamNotBound>()(
  "ForkStreamNotBound",
  {},
) {}

export type ForkOrchTransportError =
  | ForkStreamNotBound
  | EnvironmentRpcStreamFailure<typeof FORK_ORCH_WS_METHODS.subscribe>
  | { readonly _tag: string };

export interface ForkOrchTransportOptions {
  readonly buildInput: () => ForkOrchSubscribeInput;
  readonly resubscribe: Stream.Stream<unknown>;
  readonly onUnauthorized?: () => void;
}

/** One durable stream per environment; runtime owns session following and failure retries. */
export type ForkOrchTransport = (
  environmentId: EnvironmentId,
  options: ForkOrchTransportOptions,
) => Stream.Stream<
  readonly [input: ForkOrchSubscribeInput, item: ForkOrchStreamItem],
  ForkOrchTransportError
>;

type ConnectionContext = Context.Context<EnvironmentRegistry.EnvironmentRegistry>;

const RETRY_EXPECTED_FAILURE_AFTER = Duration.seconds(1);
const UNAUTHORIZED_RECHECK_AFTER = Duration.seconds(30);

// The RPC server answers a method it does not register with `Exit.die("Unknown request tag: …")`.
const isUnknownMethodDefect = (defect: unknown) => {
  const message =
    typeof defect === "string" ? defect : defect instanceof Error ? defect.message : undefined;
  return message?.startsWith(`Unknown request tag: ${FORK_ORCH_WS_METHODS.subscribe}`) === true;
};

const isUnknownMethod = (cause: Cause.Cause<unknown>) =>
  cause.reasons.some((reason) => reason._tag === "Die" && isUnknownMethodDefect(reason.defect));

const watchOrchestrationReadPermission = (environmentId: EnvironmentId): Stream.Stream<boolean> =>
  Stream.callback<boolean>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() =>
        appAtomRegistry.subscribe(
          environmentSession.sessionStateAtom(environmentId),
          (result) => {
            Queue.offerUnsafe(queue, sessionHasScope(result, AuthOrchestrationReadScope));
          },
          { immediate: true },
        ),
      ),
      (unsubscribe) => Effect.sync(unsubscribe),
    ),
  );

export interface MakeForkOrchTransportOptions {
  readonly permission?: (environmentId: EnvironmentId) => Stream.Stream<boolean>;
  readonly retryExpectedFailureAfter?: Duration.Input;
}

export const makeForkOrchTransport =
  <E>(
    connection: Effect.Effect<ConnectionContext, E>,
    transportOptions?: MakeForkOrchTransportOptions,
  ): ForkOrchTransport =>
  (environmentId, options) =>
    Stream.unwrap(
      connection.pipe(
        Effect.mapError(() => new ForkStreamNotBound()),
        Effect.flatMap((context) =>
          Effect.gen(function* () {
            const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
            const authResubscribe = yield* Queue.unbounded<void>();
            const unsupported = yield* Deferred.make<void>();
            let unauthorized = false;
            let defectRetries = 0;
            const retryDelay =
              transportOptions?.retryExpectedFailureAfter ?? RETRY_EXPECTED_FAILURE_AFTER;

            const permissionWatcher =
              transportOptions?.permission === undefined
                ? Stream.empty
                : transportOptions.permission(environmentId).pipe(
                    Stream.changes,
                    // Skip the initial snapshot so only a transition to granted wakes an auth-parked stream.
                    Stream.drop(1),
                    Stream.filter((granted) => granted),
                    Stream.tap(() =>
                      Effect.sync(() => {
                        if (!unauthorized) return;
                        unauthorized = false;
                        Queue.offerUnsafe(authResubscribe, undefined);
                      }),
                    ),
                    Stream.drain,
                  );

            // A grant seen before the auth failure never transitions again, so re-check it slowly.
            const recheckWhenAlreadyGranted =
              transportOptions?.permission === undefined
                ? Effect.void
                : Stream.runHead(transportOptions.permission(environmentId)).pipe(
                    Effect.flatMap((granted) =>
                      Option.getOrElse(granted, () => false)
                        ? Effect.sleep(UNAUTHORIZED_RECHECK_AFTER).pipe(
                            Effect.andThen(
                              Effect.sync(() => {
                                if (!unauthorized) return;
                                unauthorized = false;
                                Queue.offerUnsafe(authResubscribe, undefined);
                              }),
                            ),
                          )
                        : Effect.void,
                    ),
                  );

            const subscription = subscribeDynamicWithInput(
              FORK_ORCH_WS_METHODS.subscribe,
              () =>
                Effect.sync(() => {
                  unauthorized = false;
                  return options.buildInput();
                }),
              {
                resubscribe: Stream.merge(options.resubscribe, Stream.fromQueue(authResubscribe)),
                retryExpectedFailureAfter: retryDelay,
                // A defect parks the stream, so resubscribe after a backoff; an unknown method is final.
                onDefect: (cause) =>
                  isUnknownMethod(cause)
                    ? Deferred.succeed(unsupported, undefined).pipe(Effect.asVoid)
                    : Effect.sleep(subscriptionRetryDelay(retryDelay, defectRetries++)).pipe(
                        Effect.andThen(Queue.offer(authResubscribe, undefined)),
                        Effect.asVoid,
                      ),
                onExpectedFailure: (cause) =>
                  isAuthorizationFailure(cause)
                    ? Effect.sync(() => {
                        unauthorized = true;
                        options.onUnauthorized?.();
                      }).pipe(Effect.andThen(recheckWhenAlreadyGranted))
                    : Effect.void,
              },
            ).pipe(
              Stream.tap(() =>
                Effect.sync(() => {
                  defectRetries = 0;
                }),
              ),
            );

            const unsupportedFailure = Stream.fromEffect(Deferred.await(unsupported)).pipe(
              Stream.flatMap(() => Stream.fail(new ForkStreamNotBound())),
            );

            return Stream.merge(
              registry.followStream(environmentId, subscription),
              Stream.merge(permissionWatcher, unsupportedFailure),
              { haltStrategy: "left" },
            );
          }).pipe(Effect.provideContext(context)),
        ),
      ),
    );

let transport: ForkOrchTransport = makeForkOrchTransport(
  AtomRegistry.getResult(appAtomRegistry, connectionAtomRuntime),
  { permission: watchOrchestrationReadPermission },
);

export const forkOrchTransport: ForkOrchTransport = (environmentId, options) =>
  transport(environmentId, options);

/** Swaps the binding and returns a restore function; tests use it to feed a fake stream. */
export const provideForkOrchTransport = (next: ForkOrchTransport): (() => void) => {
  const previous = transport;
  transport = next;
  return () => {
    transport = previous;
  };
};
