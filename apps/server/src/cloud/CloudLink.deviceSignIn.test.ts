// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no generateKeyPairSync.
import * as NodeCrypto from "node:crypto";
import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts";
import { signRelayJwt } from "@t3tools/shared/relayJwt";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse, HttpServer, type HttpClientRequest } from "effect/http";
import * as NetAddress from "effect/net/NetAddress";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfigModule from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as AgentAwarenessRelay from "../relay/AgentAwarenessRelay.ts";
import * as ServerSettings from "../serverSettings.ts";
import { CLOUD_CLI_DESIRED_LINK_SECRET } from "./CliState.ts";
import * as CliTokenManager from "./CliTokenManager.ts";
import * as CloudLink from "./CloudLink.ts";
import {
  CLOUD_ENDPOINT_RUNTIME_CONFIG,
  CLOUD_LINK_REVOKED,
  CLOUD_LINKED_USER_ID,
  PUBLISH_AGENT_ACTIVITY_SECRET,
  RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
  RELAY_URL_SECRET,
} from "./config.ts";
import * as ConnectReachability from "./ConnectReachability.ts";
import * as EnvironmentKeys from "./environmentKeys.ts";
import * as ManagedEndpointRuntime from "./ManagedEndpointRuntime.ts";

const RELAY_URL = "https://relay.example.test";
const CLERK_DEVICE_URL = "https://clerk.example.test/oauth/device_authorization";
const CLERK_TOKEN_URL = "https://clerk.example.test/oauth/token";
const VERIFICATION_URL = "https://accounts.example.test/oauth/device";
const CLI_TOKEN_KEY = "test-cli-token";
const ENVIRONMENT_KEY_PAIR = "cloud-link-ed25519-key-pair";

const cloudMintKeys = NodeCrypto.generateKeyPairSync("ed25519", {
  privateKeyEncoding: { format: "pem", type: "pkcs8" },
  publicKeyEncoding: { format: "pem", type: "spki" },
});

const encode = (value: string) => new TextEncoder().encode(value);
const decode = (value: Uint8Array) => new TextDecoder().decode(value);

const idToken = (email: string) =>
  `e30.${Buffer.from(JSON.stringify({ email })).toString("base64url")}.sig`;

const approvedToken = (accessToken: string, email: string) => () =>
  Response.json({
    access_token: accessToken,
    refresh_token: `${accessToken}-refresh`,
    id_token: idToken(email),
    expires_in: 3600,
    token_type: "Bearer",
  });

const oauthError = (error: string) => () => Response.json({ error }, { status: 400 });

const linkResponse = (
  cloudUserId: string,
  endpointRuntime: object | null = {
    providerKind: "cloudflare_tunnel",
    connectorToken: "connector-token",
    tunnelId: "tunnel-1",
  },
) =>
  Response.json({
    ok: true,
    cloudUserId,
    environmentId: "env_123",
    endpoint: {
      httpBaseUrl: "https://env.example.test",
      wsBaseUrl: "wss://env.example.test",
      providerKind: endpointRuntime === null ? "manual" : "cloudflare_tunnel",
    },
    endpointRuntime,
    relayIssuer: RELAY_URL,
    environmentCredential: `${cloudUserId}-credential`,
    cloudMintPublicKey: cloudMintKeys.publicKey,
  });

const previousToken: CliTokenManager.PersistedToken = {
  accessToken: "access-previous",
  refreshToken: "refresh-previous",
  expiresAtEpochMs: Number.MAX_SAFE_INTEGER,
};

function makeHarness(
  initial: Iterable<readonly [string, string]> = [],
  options: { readonly policy?: Parameters<typeof ManagedPolicy.layerTest>[0] } = {},
) {
  const values = new Map<string, Uint8Array>(
    Array.from(initial, ([name, value]) => [name, encode(value)] as const),
  );
  const requests: Array<HttpClientRequest.HttpClientRequest> = [];
  const lock = Semaphore.makeUnsafe(1);
  const harness = {
    values,
    requests,
    /** Stored state, minus the environment key pair that `EnvironmentKeys.layer` creates. */
    linkState: () =>
      new Map(
        Array.from(values)
          .filter(([name]) => name !== ENVIRONMENT_KEY_PAIR)
          .map(([name, value]) => [name, decode(value)] as const),
      ),
    read: (name: string) => Option.map(Option.fromNullishOr(values.get(name)), decode),
    cliToken: () => Option.map(Option.fromNullishOr(values.get(CLI_TOKEN_KEY)), decode),
    clerkRequests: () => requests.filter((request) => request.url === CLERK_TOKEN_URL),
    deviceAuthorization: {
      device_code: "device-code-secret",
      user_code: "ABCD-EFGH",
      verification_uri: VERIFICATION_URL,
      verification_uri_complete: `${VERIFICATION_URL}?user_code=ABCD-EFGH`,
      expires_in: 600,
      interval: 5,
    } as Record<string, unknown>,
    token: approvedToken("access-a", "a@example.test") as
      | (() => Response)
      | Effect.Effect<Response>,
    getExisting: undefined as
      | ((
          stored: Option.Option<CliTokenManager.PersistedToken>,
        ) => Effect.Effect<
          Option.Option<CliTokenManager.PersistedToken>,
          CliTokenManager.CloudCliTokenManagerError
        >)
      | undefined,
    link: Effect.sync(() => linkResponse("user-a")),
    deleteLink: () => Response.json({ ok: true }),
    onLockRequest: Effect.void as Effect.Effect<void>,
  };

  const store: ServerSecretStore.ServerSecretStore["Service"] = {
    get: (name) => Effect.sync(() => Option.fromNullishOr(values.get(name))),
    set: (name, value) => Effect.sync(() => void values.set(name, value)),
    create: (name, value) => Effect.sync(() => void values.set(name, value)),
    getOrCreateRandom: () => Effect.die("unused"),
    remove: (name) => Effect.sync(() => void values.delete(name)),
  };

  const respond = (request: HttpClientRequest.HttpClientRequest): Effect.Effect<Response> => {
    const { url, method } = request;
    if (url === CLERK_DEVICE_URL) {
      return Effect.sync(() => Response.json(harness.deviceAuthorization));
    }
    if (url === CLERK_TOKEN_URL) {
      return typeof harness.token === "function" ? Effect.sync(harness.token) : harness.token;
    }
    if (url === `${RELAY_URL}/v1/client/environment-link-challenges`) {
      return signRelayJwt({
        privateKey: cloudMintKeys.privateKey,
        typ: "t3-link-challenge+jwt",
        payload: { iss: RELAY_URL, aud: RELAY_URL, iat: 1, exp: 301 },
      }).pipe(
        Effect.map((challenge) => Response.json({ challenge, expiresAt: "2030-01-01T00:00:00Z" })),
        Effect.provide(NodePlatformCrypto.layerSignature),
        Effect.orDie,
      );
    }
    if (url === `${RELAY_URL}/v1/client/environment-links` && method === "POST") {
      return harness.link;
    }
    if (url === `${RELAY_URL}/v1/client/environment-links/env_123` && method === "DELETE") {
      return Effect.sync(harness.deleteLink);
    }
    if (url === `${RELAY_URL}/v1/environments/env_123/tunnel/recovery`) {
      return Effect.sync(() => Response.json({ status: "ready" }));
    }
    return Effect.die(`Unexpected request ${method} ${url}`);
  };

  const provide = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.provide(
        CloudLink.layer.pipe(
          Layer.provide(EnvironmentKeys.layer),
          Layer.provide(ManagedPolicy.layerTest(options.policy)),
          Layer.provide(ServerSettings.ServerSettingsService.layerTest()),
        ),
      ),
      Effect.provideService(
        ConnectReachability.ConnectReachability,
        ConnectReachability.ConnectReachability.of({
          check: Effect.die("unused"),
          latest: Effect.succeedNone,
        }),
      ),
      Effect.provideService(
        HttpServer.HttpServer,
        HttpServer.HttpServer.of({
          address: NetAddress.inetAddressFromIpStringUnsafe("127.0.0.1", 3773),
          serve: (() => Effect.void) as HttpServer.HttpServer["Service"]["serve"],
        }),
      ),
      Effect.provideService(ServerSecretStore.ServerSecretStore, store),
      Effect.provideService(
        AgentAwarenessRelay.AgentAwarenessRelay,
        AgentAwarenessRelay.AgentAwarenessRelay.of({
          publishThread: () => Effect.void,
          drain: Effect.void,
          requestCatchUp: () => Effect.void,
          start: () => Effect.void,
        }),
      ),
      Effect.provideService(
        ServerEnvironment.ServerEnvironment,
        ServerEnvironment.ServerEnvironment.of({
          getEnvironmentId: Effect.succeed(EnvironmentId.make("env_123")),
          getDescriptor: Effect.succeed({
            environmentId: EnvironmentId.make("env_123"),
            label: "Test environment",
            platform: { os: "linux", arch: "x64" },
            serverVersion: "0.0.0-test",
            capabilities: { repositoryIdentity: true },
          }),
        }),
      ),
      Effect.provideService(
        ManagedEndpointRuntime.CloudManagedEndpointRuntime,
        ManagedEndpointRuntime.CloudManagedEndpointRuntime.of({
          applyConfig: (config) =>
            Effect.succeed(
              config === null
                ? ({ status: "disabled" } as const)
                : ({ status: "running", providerKind: "cloudflare_tunnel", pid: 123 } as const),
            ),
          recoveryRequests: Stream.empty,
          requestRecovery: () => Effect.void,
          restartConnector: () => Effect.succeed(false),
          tunnelConnected: Stream.empty,
          inspectConnector: Effect.succeed(null),
          readinessChanged: Stream.empty,
          withLinkStateLock: (effect) =>
            Effect.suspend(() => harness.onLockRequest).pipe(
              Effect.andThen(lock.withPermits(1)(effect)),
            ),
        }),
      ),
      Effect.provideService(
        EnvironmentAuth.EnvironmentAuth,
        EnvironmentAuth.EnvironmentAuth.of({} as EnvironmentAuth.EnvironmentAuth["Service"]),
      ),
      Effect.provideService(
        CliTokenManager.CloudCliTokenManager,
        CliTokenManager.CloudCliTokenManager.of({
          get: Effect.die("unused"),
          getExisting: Effect.suspend(() => {
            const stored = Option.map(
              harness.cliToken(),
              (json) => JSON.parse(json) as CliTokenManager.PersistedToken,
            );
            return harness.getExisting ? harness.getExisting(stored) : Effect.succeed(stored);
          }),
          hasCredential: Effect.die("unused"),
          store: (token) =>
            Effect.sync(() => void values.set(CLI_TOKEN_KEY, encode(JSON.stringify(token)))),
          clear: Effect.sync(() => void values.delete(CLI_TOKEN_KEY)),
        }),
      ),
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.sync(() => void requests.push(request)).pipe(
            Effect.andThen(respond(request)),
            Effect.map((response) => HttpClientResponse.fromWeb(request, response)),
          ),
        ),
      ),
      Effect.provide([
        ServerConfigModule.layerTest("/", { prefix: "t3-device-sign-in-test-" }).pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
        ),
        ConfigProvider.layer(
          ConfigProvider.fromEnv({
            env: {
              T3CODE_RELAY_URL: RELAY_URL,
              T3CODE_CLERK_PUBLISHABLE_KEY: `pk_test_${Buffer.from("clerk.example.test$").toString("base64")}`,
              T3CODE_CLERK_CLI_OAUTH_CLIENT_ID: "cli-client-id",
            },
          }),
        ),
      ]),
      Effect.scoped,
    );

  return { harness, provide };
}

const signIn = Effect.fn(function* (mode: "managed" | "publish_only" = "managed") {
  const link = yield* CloudLink.CloudLink;
  const { attemptId } = yield* link.startDeviceSignIn({ mode });
  yield* TestClock.adjust("5 seconds");
  return { link, attemptId };
});

describe("CloudLink device sign-in start", () => {
  it.effect("returns the user code and verification URL but never the device code", () => {
    const { harness, provide } = makeHarness();
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      const started = yield* link.startDeviceSignIn({ mode: "managed" });
      expect(started).toMatchObject({
        userCode: "ABCD-EFGH",
        verificationUrl: `${VERIFICATION_URL}?user_code=ABCD-EFGH`,
        intervalSeconds: 5,
        expiresInSeconds: 600,
      });
      expect(started.attemptId).toEqual(expect.any(String));
      expect(JSON.stringify(started)).not.toContain("device-code-secret");
      expect(harness.requests.map((request) => request.url)).toEqual([CLERK_DEVICE_URL]);
    }).pipe(provide);
  });

  it.effect.each([
    { name: "another host", url: "https://evil.example.test/oauth/device" },
    { name: "plain http", url: "http://accounts.example.test/oauth/device" },
  ])("rejects a verification URL on $name", ({ url }) => {
    const { harness, provide } = makeHarness();
    harness.deviceAuthorization = {
      ...harness.deviceAuthorization,
      verification_uri: url,
      verification_uri_complete: `${url}?user_code=ABCD-EFGH`,
    };
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      const error = yield* Effect.flip(link.startDeviceSignIn({ mode: "managed" }));
      expect(error).toMatchObject({
        _tag: "CloudLinkInternalError",
        operation: "device-sign-in-url",
      });
    }).pipe(provide);
  });

  it.effect("falls back to a valid verification_uri and clamps a zero interval to 1s", () => {
    const { harness, provide } = makeHarness();
    harness.deviceAuthorization = {
      ...harness.deviceAuthorization,
      verification_uri_complete: "https://evil.example.test/device?user_code=ABCD-EFGH",
      interval: 0,
    };
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      const started = yield* link.startDeviceSignIn({ mode: "managed" });
      expect(started.verificationUrl).toBe(VERIFICATION_URL);
      expect(started.intervalSeconds).toBe(1);
    }).pipe(provide);
  });
});

describe("CloudLink device sign-in poll", () => {
  it.effect(
    "answers pending without asking Clerk before the interval and backs off on slow_down",
    () => {
      const { harness, provide } = makeHarness();
      harness.token = oauthError("slow_down");
      return Effect.gen(function* () {
        const link = yield* CloudLink.CloudLink;
        const { attemptId } = yield* link.startDeviceSignIn({ mode: "managed" });
        expect(yield* link.pollDeviceSignIn({ attemptId })).toEqual({
          status: "pending",
          retryAfterSeconds: 5,
        });
        expect(harness.clerkRequests()).toHaveLength(0);

        yield* TestClock.adjust("5 seconds");
        expect(yield* link.pollDeviceSignIn({ attemptId })).toEqual({
          status: "pending",
          retryAfterSeconds: 10,
        });
        expect(harness.clerkRequests()).toHaveLength(1);

        yield* TestClock.adjust("9 seconds");
        expect(yield* link.pollDeviceSignIn({ attemptId })).toEqual({
          status: "pending",
          retryAfterSeconds: 1,
        });
        expect(harness.clerkRequests()).toHaveLength(1);
      }).pipe(provide);
    },
  );

  it.effect("rejects an unknown or expired attempt as expired", () => {
    const { provide } = makeHarness();
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId: "unknown" }))).toMatchObject({
        _tag: "CloudLinkDeviceSignInRejectedError",
        reason: "expired",
      });
      const { attemptId } = yield* link.startDeviceSignIn({ mode: "managed" });
      yield* TestClock.adjust("600 seconds");
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        reason: "expired",
      });
    }).pipe(provide);
  });

  it.effect("rejects a denied sign-in and forgets the attempt", () => {
    const { harness, provide } = makeHarness();
    harness.token = oauthError("access_denied");
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn();
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        _tag: "CloudLinkDeviceSignInRejectedError",
        reason: "denied",
      });
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        reason: "expired",
      });
      expect(harness.clerkRequests()).toHaveLength(1);
    }).pipe(provide);
  });

  it.effect("forgets a cancelled attempt", () => {
    const { harness, provide } = makeHarness();
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn();
      yield* link.cancelDeviceSignIn({ attemptId });
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        reason: "expired",
      });
      expect(harness.clerkRequests()).toHaveLength(0);
    }).pipe(provide);
  });

  it.effect("keeps at most four attempts, evicting the oldest", () => {
    const { provide } = makeHarness();
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      const attempts = yield* Effect.forEach([1, 2, 3, 4, 5], () =>
        link.startDeviceSignIn({ mode: "managed" }),
      );
      expect(
        yield* Effect.flip(link.pollDeviceSignIn({ attemptId: attempts[0]!.attemptId })),
      ).toMatchObject({ reason: "expired" });
      for (const { attemptId } of attempts.slice(1)) {
        expect(yield* link.pollDeviceSignIn({ attemptId })).toMatchObject({ status: "pending" });
      }
    }).pipe(provide);
  });
});

describe("CloudLink device sign-in completion", () => {
  it.effect("stores the credential and links a managed environment", () => {
    const { harness, provide } = makeHarness();
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn("managed");
      expect(yield* link.pollDeviceSignIn({ attemptId })).toEqual({
        status: "linked",
        identity: "a@example.test",
      });
      expect(JSON.parse(Option.getOrThrow(harness.cliToken()))).toMatchObject({
        accessToken: "access-a",
      });
      expect(harness.read(CLOUD_CLI_DESIRED_LINK_SECRET)).toEqual(Option.some("managed"));
      expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.some("user-a"));
      expect(harness.read(RELAY_URL_SECRET)).toEqual(Option.some(RELAY_URL));
      expect(harness.read(RELAY_ENVIRONMENT_CREDENTIAL_SECRET)).toEqual(
        Option.some("user-a-credential"),
      );
      expect(Option.isSome(harness.read(CLOUD_ENDPOINT_RUNTIME_CONFIG))).toBe(true);
      expect(Option.isNone(harness.read(PUBLISH_AGENT_ACTIVITY_SECRET))).toBe(true);
      const link_ = harness.requests.find((request) => request.url.endsWith("/environment-links"));
      expect(link_?.headers.authorization).toBe("Bearer access-a");
      expect(harness.requests.at(-1)?.url).toBe(
        `${RELAY_URL}/v1/environments/env_123/tunnel/recovery`,
      );
    }).pipe(provide);
  });

  it.effect("turns on publishing for a publish-only link", () => {
    const { harness, provide } = makeHarness();
    harness.link = Effect.sync(() => linkResponse("user-a", null));
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn("publish_only");
      expect(yield* link.pollDeviceSignIn({ attemptId })).toMatchObject({ status: "linked" });
      expect(harness.read(CLOUD_CLI_DESIRED_LINK_SECRET)).toEqual(Option.some("publish_only"));
      expect(harness.read(PUBLISH_AGENT_ACTIVITY_SECRET)).toEqual(Option.some("true"));
      expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.some("user-a"));
    }).pipe(provide);
  });

  it.effect("replaces a revoked link owned by another account", () => {
    const { harness, provide } = makeHarness([
      [CLOUD_LINK_REVOKED, "true"],
      [CLOUD_LINKED_USER_ID, "user-old"],
      [RELAY_URL_SECRET, RELAY_URL],
      [RELAY_ENVIRONMENT_CREDENTIAL_SECRET, "old-credential"],
    ]);
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn();
      expect(yield* link.pollDeviceSignIn({ attemptId })).toMatchObject({ status: "linked" });
      expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.some("user-a"));
      expect(harness.read(RELAY_ENVIRONMENT_CREDENTIAL_SECRET)).toEqual(
        Option.some("user-a-credential"),
      );
      expect(Option.isNone(harness.read(CLOUD_LINK_REVOKED))).toBe(true);
    }).pipe(provide);
  });

  it.effect.each([
    {
      name: "restores the previous credential and preferences",
      initial: [
        [CLI_TOKEN_KEY, JSON.stringify(previousToken)],
        [CLOUD_CLI_DESIRED_LINK_SECRET, "managed"],
        [PUBLISH_AGENT_ACTIVITY_SECRET, "false"],
      ] as const,
    },
    { name: "leaves absent credential and preferences absent", initial: [] as const },
  ])("rolls back when the relay link fails: $name", ({ initial }) => {
    const { harness, provide } = makeHarness(initial);
    harness.link = Effect.sync(() => new Response("relay down", { status: 500 }));
    const before = harness.linkState();
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn("publish_only");
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        _tag: "RelayRequestError",
      });
      expect(harness.linkState()).toEqual(before);
    }).pipe(provide);
  });

  it.effect("rolls back and releases the relay link when another account approves", () => {
    const { harness, provide } = makeHarness([
      [CLI_TOKEN_KEY, JSON.stringify(previousToken)],
      [CLOUD_LINKED_USER_ID, "user-a"],
      [RELAY_URL_SECRET, RELAY_URL],
      [RELAY_ENVIRONMENT_CREDENTIAL_SECRET, "user-a-credential"],
    ]);
    harness.token = approvedToken("access-b", "b@example.test");
    harness.link = Effect.sync(() => linkResponse("user-b"));
    const before = harness.linkState();
    return Effect.gen(function* () {
      const { link, attemptId } = yield* signIn();
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId }))).toMatchObject({
        _tag: "CloudLinkAccountMismatchError",
      });
      expect(harness.linkState()).toEqual(before);
      const deleted = harness.requests.at(-1);
      expect(deleted?.method).toBe("DELETE");
      expect(deleted?.url).toBe(`${RELAY_URL}/v1/client/environment-links/env_123`);
      expect(deleted?.headers.authorization).toBe("Bearer access-b");
    }).pipe(provide);
  });

  it.effect(
    "finishes linking and registers the tunnel when the poll is interrupted mid-request",
    () => {
      const { harness, provide } = makeHarness();
      return Effect.gen(function* () {
        const linkStarted = yield* Deferred.make<void>();
        const releaseLink = yield* Deferred.make<void>();
        harness.link = Deferred.succeed(linkStarted, undefined).pipe(
          Effect.andThen(Deferred.await(releaseLink)),
          Effect.as(linkResponse("user-a")),
        );
        const { link, attemptId } = yield* signIn();
        const poll = yield* link.pollDeviceSignIn({ attemptId }).pipe(Effect.forkChild);
        yield* Deferred.await(linkStarted);
        const interrupting = yield* Fiber.interrupt(poll).pipe(Effect.forkChild);
        yield* Deferred.succeed(releaseLink, undefined);
        yield* Fiber.join(interrupting);
        expect(Exit.hasInterrupts(yield* Fiber.await(poll))).toBe(true);
        expect(JSON.parse(Option.getOrThrow(harness.cliToken()))).toMatchObject({
          accessToken: "access-a",
        });
        expect(harness.read(CLOUD_CLI_DESIRED_LINK_SECRET)).toEqual(Option.some("managed"));
        expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.some("user-a"));
        expect(harness.requests.map((request) => request.url)).toContain(
          `${RELAY_URL}/v1/environments/env_123/tunnel/recovery`,
        );
      }).pipe(provide);
    },
  );

  it.effect(
    "completes re-sign-in when refreshing the previous CLI credential fails with CloudCliCredentialRefreshError",
    () => {
      const { harness, provide } = makeHarness([
        [CLI_TOKEN_KEY, JSON.stringify(previousToken)],
        [CLOUD_LINKED_USER_ID, "user-old"],
        [CLOUD_LINK_REVOKED, "true"],
        [CLOUD_CLI_DESIRED_LINK_SECRET, "managed"],
      ]);
      harness.getExisting = (stored) =>
        Option.isSome(stored) && stored.value.accessToken === previousToken.accessToken
          ? Effect.fail(
              new CliTokenManager.CloudCliCredentialRefreshError({
                cause: new Error("refresh token revoked"),
                status: 400,
              }),
            )
          : Effect.succeed(stored);
      return Effect.gen(function* () {
        const { link, attemptId } = yield* signIn("managed");
        expect(yield* link.pollDeviceSignIn({ attemptId })).toMatchObject({
          status: "linked",
          identity: "a@example.test",
        });
        expect(JSON.parse(Option.getOrThrow(harness.cliToken()))).toMatchObject({
          accessToken: "access-a",
        });
        expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.some("user-a"));
        expect(harness.read(CLOUD_LINK_REVOKED)).toEqual(Option.none());
      }).pipe(provide);
    },
  );

  it.effect("does not link when cancelled while polling Clerk for approval", () => {
    const { harness, provide } = makeHarness();
    return Effect.gen(function* () {
      const tokenPollStarted = yield* Deferred.make<void>();
      const releaseTokenPoll = yield* Deferred.make<void>();
      harness.token = Deferred.succeed(tokenPollStarted, undefined).pipe(
        Effect.andThen(Deferred.await(releaseTokenPoll)),
        Effect.andThen(Effect.sync(approvedToken("access-a", "a@example.test"))),
      );
      const { link, attemptId } = yield* signIn("managed");
      const poll = yield* link.pollDeviceSignIn({ attemptId }).pipe(Effect.forkChild);
      yield* Deferred.await(tokenPollStarted);
      yield* link.cancelDeviceSignIn({ attemptId });
      yield* Deferred.succeed(releaseTokenPoll, undefined);
      expect(yield* Effect.flip(Fiber.join(poll))).toMatchObject({
        _tag: "CloudLinkDeviceSignInRejectedError",
        reason: "expired",
      });
      expect(Option.isNone(harness.cliToken())).toBe(true);
      expect(harness.read(CLOUD_LINKED_USER_ID)).toEqual(Option.none());
      expect(
        harness.requests.some(
          (request) => request.url === `${RELAY_URL}/v1/client/environment-links`,
        ),
      ).toBe(false);
    }).pipe(provide);
  });
});

describe("CloudLink device sign-out", () => {
  const linkedState = [
    [CLI_TOKEN_KEY, JSON.stringify({ ...previousToken, accessToken: "access-a" })],
    [CLOUD_CLI_DESIRED_LINK_SECRET, "managed"],
    [CLOUD_LINKED_USER_ID, "user-a"],
    [RELAY_URL_SECRET, RELAY_URL],
    [RELAY_ENVIRONMENT_CREDENTIAL_SECRET, "user-a-credential"],
    [PUBLISH_AGENT_ACTIVITY_SECRET, "true"],
  ] as const;

  it.effect.each([
    { name: "the relay accepts", status: 200 },
    { name: "the relay fails", status: 500 },
  ])("unlinks, removes the relay link, and clears the credential when $name", ({ status }) => {
    const { harness, provide } = makeHarness(linkedState);
    harness.deleteLink = () => Response.json({ ok: status === 200 }, { status });
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      expect(yield* link.deviceSignOut()).toMatchObject({ ok: true });
      expect(harness.requests).toHaveLength(1);
      expect(harness.requests[0]?.method).toBe("DELETE");
      expect(harness.requests[0]?.url).toBe(`${RELAY_URL}/v1/client/environment-links/env_123`);
      expect(harness.requests[0]?.headers.authorization).toBe("Bearer access-a");
      expect([...harness.linkState().keys()]).toEqual([]);
    }).pipe(provide);
  });

  it.effect("waits for an in-flight sign-in to finish before clearing it", () => {
    const { harness, provide } = makeHarness();
    return Effect.gen(function* () {
      const linkStarted = yield* Deferred.make<void>();
      const releaseLink = yield* Deferred.make<void>();
      const signOutWaiting = yield* Deferred.make<void>();
      harness.link = Deferred.succeed(linkStarted, undefined).pipe(
        Effect.andThen(Deferred.await(releaseLink)),
        Effect.as(linkResponse("user-a", null)),
      );
      const { link, attemptId } = yield* signIn("publish_only");
      const poll = yield* link.pollDeviceSignIn({ attemptId }).pipe(Effect.forkChild);
      yield* Deferred.await(linkStarted);
      harness.onLockRequest = Deferred.succeed(signOutWaiting, undefined).pipe(Effect.asVoid);
      const signOut = yield* link.deviceSignOut().pipe(Effect.forkChild);
      yield* Deferred.await(signOutWaiting);
      // Sign-out is queued on the lock; nothing has been cleared yet.
      expect(Option.isSome(harness.cliToken())).toBe(true);
      expect(harness.requests.some((request) => request.method === "DELETE")).toBe(false);

      yield* Deferred.succeed(releaseLink, undefined);
      expect(yield* Fiber.join(poll)).toMatchObject({ status: "linked" });
      expect(yield* Fiber.join(signOut)).toMatchObject({ ok: true });
      expect([...harness.linkState().keys()]).toEqual([]);
      expect(harness.requests.at(-1)?.headers.authorization).toBe("Bearer access-a");
    }).pipe(provide);
  });

  it.effect("refuses sign-in under a managed policy without Connect but still signs out", () => {
    const { harness, provide } = makeHarness([[CLI_TOKEN_KEY, JSON.stringify(previousToken)]], {
      policy: { schemaVersion: 1, organization: "Example Corp", limits: { connect: false } },
    });
    return Effect.gen(function* () {
      const link = yield* CloudLink.CloudLink;
      expect(yield* Effect.flip(link.startDeviceSignIn({ mode: "managed" }))).toMatchObject({
        _tag: "ManagedPolicyRefusedError",
      });
      expect(yield* Effect.flip(link.pollDeviceSignIn({ attemptId: "any" }))).toMatchObject({
        _tag: "ManagedPolicyRefusedError",
      });
      expect(yield* link.deviceSignOut()).toMatchObject({ ok: true });
      expect(Option.isNone(harness.cliToken())).toBe(true);
      expect(harness.requests).toHaveLength(0);
    }).pipe(provide);
  });
});
