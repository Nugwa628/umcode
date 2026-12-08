import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  AuthAccessTokenType,
  AuthEnvironmentBootstrapTokenType,
  AuthTokenExchangeGrantType,
  EnvironmentHttpApi,
  EnvironmentId,
} from "@t3tools/contracts";
import {
  RelayEnvironmentLinkProofPayload,
  type RelayLinkProofRequest,
} from "@t3tools/contracts/relay";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientResponse, HttpServer } from "effect/http";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as NetAddress from "effect/net/NetAddress";
import { decodeRelayJwt, RELAY_LINK_PROOF_TYP, verifyRelayJwt } from "@t3tools/shared/relayJwt";

import * as EnvironmentKeys from "./environmentKeys.ts";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as AuthHttp from "../auth/http.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ServerHttp from "../http.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AgentAwarenessRelay from "../relay/AgentAwarenessRelay.ts";
import * as CliTokenManager from "./CliTokenManager.ts";
import * as CloudLink from "./CloudLink.ts";
import * as ConnectHttp from "./http.ts";
import * as ConnectReachability from "./ConnectReachability.ts";
import * as ManagedEndpointRuntime from "./ManagedEndpointRuntime.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";

const DESKTOP_BOOTSTRAP_TOKEN = "test-desktop-bootstrap-token";
const NON_LOOPBACK_ORIGIN = "http://172.24.162.233:3773";
const proofRequest: RelayLinkProofRequest = {
  challenge: "test-challenge",
  relayIssuer: "https://relay.example.test",
  endpoint: {
    providerKind: "cloudflare_tunnel",
    httpBaseUrl: "https://environment.example.test",
    wsBaseUrl: "wss://environment.example.test",
  },
  origin: { localHttpHost: "127.0.0.1", localHttpPort: 3773 },
};
const decodeLinkProofPayload = Schema.decodeUnknownEffect(RelayEnvironmentLinkProofPayload);

class LinkProofTestApi extends HttpApi.make("environment").add(
  EnvironmentHttpApi.groups.auth,
  EnvironmentHttpApi.groups.connect,
) {}

const layerConfig = Layer.effect(
  ServerConfig.ServerConfig,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    return {
      ...config,
      mode: "desktop" as const,
      host: "0.0.0.0",
      port: 3773,
      desktopBootstrapToken: DESKTOP_BOOTSTRAP_TOKEN,
    };
  }),
).pipe(Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-link-proof-test-" })));

// Real credential issuance, verification, origin checks and signing; no relay or tunnel is started.
const layerLinkProofRoutes = HttpApiBuilder.layer(LinkProofTestApi).pipe(
  Layer.provide([AuthHttp.layer, ConnectHttp.layer]),
  Layer.provide(AuthHttp.layerAuthenticatedAuth),
  Layer.provide(ServerHttp.layerApiBodyLimit),
  Layer.provide(CloudLink.layer),
  Layer.provide(ServerSettings.ServerSettingsService.layerTest()),
  Layer.provide(EnvironmentKeys.layer),
  Layer.provide(
    Layer.mock(ConnectReachability.ConnectReachability)({ latest: Effect.succeedNone }),
  ),
  Layer.provide(EnvironmentAuth.layer),
  Layer.provide([
    ManagedPolicy.layerTest(),
    SqlitePersistence.layerMemory,
    ServerEnvironment.layerIdentity,
    Layer.mock(ServerEnvironment.ServerEnvironment)({
      getDescriptor: Effect.succeed({
        environmentId: EnvironmentId.make("wsl-environment"),
        label: "WSL",
        platform: { os: "linux", arch: "x64" },
        serverVersion: "0.0.0-test",
        capabilities: { repositoryIdentity: false },
      }),
    }),
    Layer.mock(ManagedEndpointRuntime.CloudManagedEndpointRuntime)({
      withLinkStateLock: (effect) => effect,
    }),
    Layer.mock(CliTokenManager.CloudCliTokenManager)({}),
    Layer.mock(AgentAwarenessRelay.AgentAwarenessRelay)({}),
    Layer.mock(HttpServer.HttpServer)({
      address: NetAddress.inetAddressFromIpStringUnsafe("0.0.0.0", 3773),
    }),
    // Only Clerk's device-authorization endpoints answer; the relay is never called.
    Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make((request) => {
        switch (request.url) {
          case "https://clerk.example.test/oauth/device_authorization":
            return Effect.succeed(
              HttpClientResponse.fromWeb(
                request,
                Response.json({
                  device_code: "device-code",
                  user_code: "ABCD-EFGH",
                  verification_uri: "https://accounts.example.test/oauth/device",
                  expires_in: 600,
                  interval: 0,
                }),
              ),
            );
          case "https://clerk.example.test/oauth/token":
            return Effect.succeed(
              HttpClientResponse.fromWeb(
                request,
                Response.json({ error: "authorization_pending" }, { status: 400 }),
              ),
            );
          default:
            return Effect.die("Unexpected relay call");
        }
      }),
    ),
    ConfigProvider.layer(
      ConfigProvider.fromEnv({
        env: {
          T3CODE_RELAY_URL: "https://relay.example.test",
          T3CODE_CLERK_PUBLISHABLE_KEY: `pk_test_${btoa("clerk.example.test$")}`,
          T3CODE_CLERK_CLI_OAUTH_CLIENT_ID: "cli-client-id",
        },
      }),
    ),
  ]),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provide(layerConfig),
  Layer.provideMerge(HttpPlatform.layer.pipe(Layer.provideMerge(Etag.layerWeak))),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const responseJson = (response: Response) => Effect.promise(() => response.json());

// Scoped: the web handler and its layer are disposed when the test's scope closes.
const linkProofClient = Effect.gen(function* () {
  const { handler } = yield* Effect.acquireRelease(
    Effect.sync(() => HttpRouter.toWebHandler(layerLinkProofRoutes, { disableLogger: true })),
    (web) => Effect.promise(() => web.dispose()),
  );
  const post = (
    path: string,
    payload: unknown,
    headers?: Record<string, string>,
    origin = NON_LOOPBACK_ORIGIN,
  ) =>
    Effect.promise(() =>
      handler(
        new Request(`${origin}${path}`, {
          method: "POST",
          headers: { "content-type": "application/json", ...headers },
          body: JSON.stringify(payload),
        }),
      ),
    );
  const exchange = Effect.fnUntraced(function* (credential: string, scope?: string) {
    const response = yield* Effect.promise(() =>
      handler(
        new Request(`${NON_LOOPBACK_ORIGIN}/oauth/token`, {
          method: "POST",
          body: new URLSearchParams({
            grant_type: AuthTokenExchangeGrantType,
            subject_token: credential,
            subject_token_type: AuthEnvironmentBootstrapTokenType,
            requested_token_type: AuthAccessTokenType,
            ...(scope ? { scope } : {}),
          }),
        }),
      ),
    );
    expect(response.status).toBe(200);
    const payload = (yield* responseJson(response)) as { access_token: string };
    return payload.access_token;
  });
  const linkableHere = (token: string) =>
    Effect.promise(() =>
      handler(
        new Request(`${NON_LOOPBACK_ORIGIN}/api/connect/link-state`, {
          headers: { authorization: `Bearer ${token}` },
        }),
      ),
    ).pipe(
      Effect.flatMap(responseJson),
      Effect.map((state) => (state as { linkableHere?: boolean }).linkableHere),
    );
  return { post, exchange, linkableHere };
});

describe("link proof over a non-loopback transport", () => {
  it.effect(
    "signs this server's loopback origin for a remote client allowed to configure the relay",
    () =>
      Effect.gen(function* () {
        const { post, exchange } = yield* linkProofClient;
        const admin = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN);
        const paired = yield* post(
          "/api/auth/pairing-token",
          { scopes: ["relay:read", "relay:configure"] },
          { authorization: `Bearer ${admin}` },
        );
        expect(paired.status).toBe(200);
        const { credential } = (yield* responseJson(paired)) as { credential: string };
        const token = yield* exchange(credential);
        // The caller's origin and forwarding headers must not steer the tunnel elsewhere.
        const response = yield* post(
          "/api/connect/link-proof",
          { ...proofRequest, origin: { localHttpHost: "172.24.162.233", localHttpPort: 5432 } },
          { authorization: `Bearer ${token}`, "x-forwarded-host": "evil.example.test" },
        );
        expect(response.status).toBe(200);
        expect(response.headers.get("cache-control")).toBe("no-store");
        const proof = (yield* responseJson(response)) as string;
        const unverified = yield* decodeRelayJwt(proof).pipe(
          Effect.flatMap(decodeLinkProofPayload),
        );
        yield* TestClock.setTime(unverified.iat * 1_000);
        const verified = yield* verifyRelayJwt(RelayEnvironmentLinkProofPayload, {
          publicKey: unverified.environmentPublicKey,
          token: proof,
          typ: RELAY_LINK_PROOF_TYP,
          issuer: "t3-env:wsl-environment",
          audience: proofRequest.relayIssuer,
        });
        expect(verified).toMatchObject({
          origin: { localHttpHost: "127.0.0.1", localHttpPort: 3773 },
          endpoint: proofRequest.endpoint,
          challenge: proofRequest.challenge,
        });
      }).pipe(Effect.provide(NodeCrypto.layerSignature)),
  );

  it.effect("offers Turn on to any session allowed to configure the relay", () =>
    Effect.gen(function* () {
      const { post, exchange, linkableHere } = yield* linkProofClient;
      const desktop = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN);
      const pair = (scopes: ReadonlyArray<string>) =>
        post("/api/auth/pairing-token", { scopes }, { authorization: `Bearer ${desktop}` }).pipe(
          Effect.flatMap(responseJson),
          Effect.flatMap((paired) => exchange((paired as { credential: string }).credential)),
        );
      expect(yield* linkableHere(desktop)).toBe(true);
      const remote = yield* pair(["relay:read", "relay:write", "relay:configure"]);
      expect(yield* linkableHere(remote)).toBe(true);
      expect(yield* linkableHere(yield* pair(["relay:read", "relay:write"]))).toBe(false);
      expect(yield* linkableHere(yield* pair(["relay:read", "relay:configure"]))).toBe(false);
    }),
  );

  it.effect("requires relay configuration permission even for desktop bootstrap", () =>
    Effect.gen(function* () {
      const { post, exchange } = yield* linkProofClient;
      const token = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN, "relay:write");
      const response = yield* post("/api/connect/link-proof", proofRequest, {
        authorization: `Bearer ${token}`,
      });
      expect(response.status).toBe(403);
      expect(yield* responseJson(response)).toMatchObject({
        code: "insufficient_scope",
        requiredScope: "relay:write",
        requiredPermission: "relay:configure",
      });
    }),
  );

  it.effect("allows relay writers to set preferences without creating a link", () =>
    Effect.gen(function* () {
      const { post, exchange } = yield* linkProofClient;
      const path = "/api/connect/live-activity-preference";
      const payload = { liveActivitiesEnabled: true };
      const readToken = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN, "relay:read");
      const denied = yield* post(path, payload, { authorization: `Bearer ${readToken}` });
      expect(denied.status).toBe(403);

      const writeToken = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN, "relay:write");
      const unlinked = yield* post(path, payload, { authorization: `Bearer ${writeToken}` });
      expect(unlinked.status).toBe(200);
      expect(yield* responseJson(unlinked)).toEqual({ ok: false });
    }),
  );

  it.effect("requires explicit permission to configure the relay", () =>
    Effect.gen(function* () {
      const { post, exchange } = yield* linkProofClient;
      const admin = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN);
      const paired = yield* post(
        "/api/auth/pairing-token",
        {},
        { authorization: `Bearer ${admin}` },
      );
      expect(paired.status).toBe(200);
      const { credential } = (yield* responseJson(paired)) as { credential: string };
      const token = yield* exchange(credential);
      const response = yield* post(
        "/api/connect/relay-config",
        {
          relayUrl: "https://relay.example.test",
          cloudUserId: "test-link-owner",
          environmentCredential: "test-environment-credential",
          cloudMintPublicKey: "test-public-key",
          endpointRuntime: null,
        },
        { authorization: `Bearer ${token}` },
      );
      expect(response.status).toBe(403);
      expect(yield* responseJson(response)).toMatchObject({
        code: "insufficient_scope",
        requiredPermission: "relay:configure",
      });
    }),
  );

  it.effect("rejects unauthenticated requests", () =>
    Effect.gen(function* () {
      const { post } = yield* linkProofClient;
      const response = yield* post("/api/connect/link-proof", proofRequest);
      expect(response.status).toBe(401);
    }),
  );

  it.effect("answers 413 to a relay proof body over the API limit", () =>
    Effect.gen(function* () {
      const { post } = yield* linkProofClient;
      const payload = { proof: "x".repeat(ServerHttp.API_MAX_BODY_BYTES) };
      for (const path of ["/api/t3-connect/health", "/api/t3-connect/mint-credential"]) {
        expect((yield* post(path, payload)).status, path).toBe(413);
      }
    }),
  );
});

describe("device sign-in over HTTP", () => {
  const deviceSignInPaths = [
    "/api/connect/device-sign-in",
    "/api/connect/device-sign-in/poll",
    "/api/connect/device-sign-in/cancel",
  ];
  const payloadFor = (path: string) =>
    path === "/api/connect/device-sign-in" ? { mode: "managed" } : { attemptId: "unknown" };

  it.effect("requires relay configure and write permission to sign in, and write to sign out", () =>
    Effect.gen(function* () {
      const { post, exchange } = yield* linkProofClient;
      const desktop = yield* exchange(DESKTOP_BOOTSTRAP_TOKEN);
      const pair = (scopes: ReadonlyArray<string>) =>
        post("/api/auth/pairing-token", { scopes }, { authorization: `Bearer ${desktop}` }).pipe(
          Effect.flatMap(responseJson),
          Effect.flatMap((paired) => exchange((paired as { credential: string }).credential)),
        );
      const configureOnly = yield* pair(["relay:read", "relay:configure"]);
      const writeOnly = yield* pair(["relay:read", "relay:write"]);
      for (const path of [...deviceSignInPaths, "/api/connect/device-sign-out"]) {
        expect((yield* post(path, payloadFor(path))).status, path).toBe(401);
      }
      for (const path of deviceSignInPaths) {
        for (const token of [configureOnly, writeOnly]) {
          const response = yield* post(path, payloadFor(path), {
            authorization: `Bearer ${token}`,
          });
          expect(response.status, path).toBe(403);
        }
      }
      const signOut = yield* post(
        "/api/connect/device-sign-out",
        {},
        { authorization: `Bearer ${configureOnly}` },
      );
      expect(signOut.status).toBe(403);
      expect(yield* responseJson(signOut)).toMatchObject({ requiredPermission: "relay:write" });
    }),
  );

  it.effect("keeps sign-in responses out of caches and answers a stale attempt with 400", () =>
    Effect.gen(function* () {
      const { post, exchange } = yield* linkProofClient;
      const authorization = `Bearer ${yield* exchange(DESKTOP_BOOTSTRAP_TOKEN)}`;
      const started = yield* post(
        "/api/connect/device-sign-in",
        { mode: "managed" },
        { authorization },
      );
      expect(started.status).toBe(200);
      expect(started.headers.get("cache-control")).toBe("no-store");
      expect(started.headers.get("pragma")).toBe("no-cache");
      const { attemptId } = (yield* responseJson(started)) as { attemptId: string };

      yield* TestClock.adjust("1 second");
      const polled = yield* post(
        "/api/connect/device-sign-in/poll",
        { attemptId },
        { authorization },
      );
      expect(polled.status).toBe(200);
      expect(polled.headers.get("cache-control")).toBe("no-store");
      expect(polled.headers.get("pragma")).toBe("no-cache");
      expect(yield* responseJson(polled)).toEqual({ status: "pending", retryAfterSeconds: 1 });

      const stale = yield* post(
        "/api/connect/device-sign-in/poll",
        { attemptId: "unknown" },
        { authorization },
      );
      expect(stale.status).toBe(400);
      expect(yield* responseJson(stale)).toMatchObject({
        message: new CloudLink.CloudLinkDeviceSignInRejectedError({ reason: "expired" }).message,
      });
    }),
  );
});
