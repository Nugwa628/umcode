import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientResponse } from "effect/http";

import {
  applyModesEvent,
  archivePlanAt,
  BURN_SECTIONS,
  coalesceDirtyOps,
  deleteCooldownAt,
  DOCK_SECTIONS,
  fetchMemberAt,
  fetchQuestionDetailAt,
  fetchModesAt,
  fetchPlanAt,
  fetchQuestionsAt,
  fetchRoleGuidelinesPreviewAt,
  mergeOps,
  modesStreamAt,
  type ModesState,
  opsStreamAt,
  type OpsState,
  type PlanState,
  planStreamAt,
  type QuestionsState,
  questionsStreamAt,
  putModeAt,
  postAgentCancelAt,
  postFlagDismissAt,
  postTodoActionAt,
  putGlobalRoleGuidelinesAt,
  putModeWithRetry,
  putRoleAt,
  putRootOverrideAt,
  putRootRoleGuidelinesAt,
  readyModes,
  type ReadyModes,
  reopenPlanDecisionAt,
  resolvePlanDecisionAt,
  resolvePlanDecisionsBatchAt,
  saveRebased,
  SNAPSHOT_SECTIONS,
} from "./client";
import { emptyPlanView, type PlanView } from "./planWire";
import {
  blockingCooldowns,
  cooldownFor,
  formatRemaining,
  orderInstances,
  usedByInstance,
  usedByText,
} from "./usage/limits";
import {
  CooldownView,
  FlagView,
  HoldsView,
  ModeResponse,
  type OpsEvent,
  OpsPartialResponse,
  OpsResponse,
  RoleConfigView,
  RoleRoute,
  RootRoles,
  TodoItem,
  TreeBurn,
  TreeNode,
  type ModesResponse,
} from "./wire";

const THREAD = "thread-1";

const respond = (
  status: number,
  body: string,
  contentType = "application/json",
): HttpClient.HttpClient =>
  HttpClient.make((request) =>
    Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(body, { status, headers: { "content-type": contentType } }),
      ),
    ),
  );

const root = (threadId: string, active = 0, activeScripts = 0, revision = 1) => ({
  threadId,
  maxDepth: 3,
  maxActive: 24,
  revision,
  summary: { active, activeScripts },
});

const ROLE = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
};

const modesBody = (over: Partial<Record<keyof ModesResponse, unknown>> = {}) =>
  JSON.stringify({
    version: 1,
    roots: [root(THREAD, 2, 1)],
    members: [{ threadId: "child-1", rootThreadId: THREAD, roleSlug: "reviewer" }],
    roles: [ROLE],
    truncated: false,
    ...over,
  });

const MODE = {
  threadId: THREAD,
  enabled: true,
  revision: 4,
  source: "owner",
  maxDepth: 3,
  maxActive: 24,
  quietAfterMs: 540_000,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
};

const NODE = {
  threadId: THREAD,
  taskId: null,
  parentThreadId: null,
  depth: 0,
  kind: "root",
  title: "Coordinator",
  link: "/e/t",
  status: "working",
  providerInstanceId: "codex",
  model: "gpt",
  effort: null,
  tokens: { total: 12_400, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  startedAt: null,
  endedAt: null,
};

const opsBody = (active: number) =>
  JSON.stringify({
    version: 1,
    mode: MODE,
    summary: { active, activeScripts: 0 },
    tree: [NODE],
  });

const UNSUPPORTED = { _tag: "Unsupported" };

describe("fetchModesAt", () => {
  const fetchWith = (client: HttpClient.HttpClient) =>
    fetchModesAt("http://x/api/fork/orchestration/modes").pipe(
      Effect.provideService(HttpClient.HttpClient, client),
    );

  it.effect("accepts a v1 snapshot with roots, members and roles", () =>
    Effect.gen(function* () {
      const result = yield* fetchWith(respond(200, modesBody()));
      expect(result).toMatchObject({ _tag: "Ok" });
      if (result._tag !== "Ok") return;
      expect(result.data.roots[0]?.summary).toEqual({ active: 2, activeScripts: 1 });
      expect(result.data.roles[0]?.glyph).toBe("scan-eye");
    }),
  );

  it.effect("reads a stock server as Unsupported, never as an error", () =>
    Effect.gen(function* () {
      expect(yield* fetchWith(respond(200, "<html></html>", "text/html"))).toEqual(UNSUPPORTED);
      expect(yield* fetchWith(respond(404, "not found", "text/plain"))).toEqual(UNSUPPORTED);
      expect(yield* fetchWith(respond(404, "{}"))).toEqual(UNSUPPORTED);
      expect(yield* fetchWith(respond(200, '{"version":2}'))).toEqual(UNSUPPORTED);
      expect(
        yield* fetchWith(respond(200, modesBody({ roles: [{ ...ROLE, glyph: "rocket-x" }] }))),
      ).toEqual(UNSUPPORTED);
    }),
  );

  it.effect("drops a cooldown row with an unknown reason instead of the whole snapshot", () =>
    Effect.gen(function* () {
      const row = {
        providerInstanceId: "antigravity",
        model: "*",
        reason: "usage_limit",
        sourceThreadId: null,
        detail: null,
        startedAt: "2026-12-04T12:00:00.000Z",
        until: "2026-12-04T13:00:00.000Z",
      };
      const result = yield* fetchWith(
        respond(200, modesBody({ cooldowns: [{ ...row, reason: "brownout" }, row] })),
      );
      expect(result).toMatchObject({ _tag: "Ok" });
      if (result._tag !== "Ok") return;
      expect(readyModes(result.data, null).cooldowns).toEqual([row]);
    }),
  );

  it.effect("marks a 5xx retryable and relays the fork's own error message", () =>
    Effect.gen(function* () {
      expect(yield* fetchWith(respond(503, "down", "text/plain"))).toEqual({
        _tag: "Failed",
        message: "The server answered 503.",
        retryable: true,
      });
      const body = JSON.stringify({ error: "forbidden", message: "No access." });
      expect(yield* fetchWith(respond(403, body))).toEqual({
        _tag: "Failed",
        message: "No access.",
      });
    }),
  );
});

describe("fetchMemberAt", () => {
  const fetchWith = (client: HttpClient.HttpClient) =>
    fetchMemberAt("http://x/api/fork/orchestration/members/child-1").pipe(
      Effect.provideService(HttpClient.HttpClient, client),
    );

  it.effect("reads a member with its role", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({
        version: 1,
        threadId: "child-1",
        rootThreadId: THREAD,
        depth: 2,
        kind: "subagent",
        role: ROLE,
      });
      const result = yield* fetchWith(respond(200, body));
      expect(result).toMatchObject({ _tag: "Ok" });
    }),
  );

  it.effect("tells a non-member (the fork's own 404) from a stock server", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({ error: "member_not_found", message: "Not a member." });
      expect(yield* fetchWith(respond(404, body))).toEqual({ _tag: "NotFound" });
      expect(yield* fetchWith(respond(404, "not found", "text/plain"))).toEqual(UNSUPPORTED);
    }),
  );
});

describe("fetchQuestionDetailAt", () => {
  const fetchWith = (client: HttpClient.HttpClient) =>
    fetchQuestionDetailAt("http://x/api/fork/orchestration/threads/t/questions/q1").pipe(
      Effect.provideService(HttpClient.HttpClient, client),
    );

  it.effect("reads the full question, context and options", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({
        version: 1,
        question: {
          questionId: "q1",
          askerThreadId: "child-1",
          targetThreadId: THREAD,
          depth: 2,
          blocking: true,
          escalatedAs: null,
          createdAt: "2026-12-05T10:00:00.000Z",
          preview: "Which db?",
          rootThreadId: THREAD,
          status: "open",
          question: "Which db should the cache use?",
          context: "Redis is unavailable here.",
          options: [{ label: "sqlite", detail: "local file" }, { label: "memory" }],
          escalatedFrom: null,
          answer: null,
          answeredBy: null,
          closeReason: null,
          closedAt: null,
        },
      });
      const result = yield* fetchWith(respond(200, body));
      expect(result).toMatchObject({
        _tag: "Ok",
        data: { question: { question: "Which db should the cache use?" } },
      });
    }),
  );

  it.effect("tells a missing question from a stock server", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({ error: "not_found", message: "That question does not exist." });
      expect(yield* fetchWith(respond(404, body))).toEqual({ _tag: "NotFound" });
      expect(yield* fetchWith(respond(404, "not found", "text/plain"))).toEqual(UNSUPPORTED);
    }),
  );
});

const readyOf = (response: string): ReadyModes =>
  readyModes(JSON.parse(response) as ModesResponse, null);

describe("applyModesEvent", () => {
  const ready = readyOf(modesBody());

  it("applies a summary to the root in place, without a refetch", () => {
    const step = applyModesEvent(ready, {
      type: "summary",
      threadId: THREAD as never,
      summary: { active: 5, activeScripts: 2 },
    });
    expect(step.refetch).toBe(false);
    const next = step.state as ReadyModes;
    expect(next.roots.get(THREAD)?.summary).toEqual({ active: 5, activeScripts: 2 });
    expect(next.members).toBe(ready.members);
  });

  it("ignores a summary that changes nothing or names no root", () => {
    const same = applyModesEvent(ready, {
      type: "summary",
      threadId: THREAD as never,
      summary: { active: 2, activeScripts: 1 },
    });
    expect(same).toEqual({ state: null, refetch: false });
    const other = applyModesEvent(ready, {
      type: "summary",
      threadId: "elsewhere" as never,
      summary: { active: 1, activeScripts: 1 },
    });
    expect(other).toEqual({ state: null, refetch: false });
  });

  it("bumps the epoch, which ends every cached miss, only when a root is switched on", () => {
    const on = applyModesEvent(ready, {
      type: "changed",
      threadId: THREAD as never,
      enabled: true,
    });
    expect(on.refetch).toBe(true);
    expect((on.state as ReadyModes).epoch).toBe(ready.epoch + 1);
    const off = applyModesEvent(ready, {
      type: "changed",
      threadId: THREAD as never,
      enabled: false,
    });
    expect(off.refetch).toBe(true);
    expect((off.state as ReadyModes).epoch).toBe(ready.epoch);
  });

  it("bumps the epoch of each thread a members event names", () => {
    const step = applyModesEvent(ready, {
      type: "members",
      rootThreadId: THREAD as never,
      threadIds: ["child-1" as never, "child-2" as never],
    });
    const next = step.state as ReadyModes;
    expect(step.refetch).toBe(true);
    expect(next.memberEpochs.get("child-1")).toBe(1);
    expect(next.memberEpochs.get("child-2")).toBe(1);
    expect(next.memberEpochs.get("child-3")).toBeUndefined();
  });

  it("reads again on ready and on roles", () => {
    expect(applyModesEvent(ready, { type: "ready" }).refetch).toBe(true);
    expect(applyModesEvent(ready, { type: "roles" }).refetch).toBe(true);
  });
});

describe("readyModes", () => {
  it("keeps the identity of an entry a refetch did not change", () => {
    const first = readyOf(modesBody());
    const second = readyModes(
      JSON.parse(
        modesBody({ roots: [root(THREAD, 2, 1), root("thread-2", 1, 0)] }),
      ) as ModesResponse,
      first,
    );
    expect(second.roots.get(THREAD)).toBe(first.roots.get(THREAD));
    expect(second.members.get("child-1")).toBe(first.members.get("child-1"));
    expect(second.roles.get("reviewer")).toBe(first.roles.get("reviewer"));
    expect(second.roots.has("thread-2")).toBe(true);
  });

  it("carries the epochs over", () => {
    const first = {
      ...readyOf(modesBody()),
      epoch: 3,
      memberEpochs: new Map([["child-1", 2]]),
    };
    const second = readyModes(JSON.parse(modesBody()) as ModesResponse, first);
    expect(second.epoch).toBe(3);
    expect(second.memberEpochs.get("child-1")).toBe(2);
  });
});

const sse = (...events: ReadonlyArray<object>) =>
  events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join("");

const NO_RETRY = { read: Schedule.recurs(0), reconnect: Schedule.recurs(1) };

interface Served {
  readonly snapshots: { count: number };
  readonly snapshotUrls: Array<string>;
  readonly connections: { count: number };
  readonly client: HttpClient.HttpClient;
}

// Each events connection plays its body and closes; later ones are absent routes, so the stream ends.
const serve = (options: {
  readonly snapshot?: (
    call: number,
    url: string,
  ) => { readonly status: number; readonly body: string; readonly type?: string };
  readonly snapshotEffect?: (
    call: number,
    url: string,
  ) => Effect.Effect<{ readonly status: number; readonly body: string; readonly type?: string }>;
  readonly streams: ReadonlyArray<string | ReadableStream<Uint8Array>>;
}): Served => {
  const snapshots = { count: 0 };
  const snapshotUrls: Array<string> = [];
  const connections = { count: 0 };
  const client = HttpClient.make((request) => {
    const path = new URL(request.url).pathname;
    if (path.endsWith("/events")) {
      const body = options.streams[connections.count++];
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          body === undefined
            ? new Response("nope", { status: 404, headers: { "content-type": "text/plain" } })
            : new Response(body, { headers: { "content-type": "text/event-stream" } }),
        ),
      );
    }
    const call = snapshots.count++;
    snapshotUrls.push(request.url);
    const replyEffect = options.snapshotEffect
      ? options.snapshotEffect(call, request.url)
      : Effect.succeed(options.snapshot!(call, request.url));
    return replyEffect.pipe(
      Effect.map((reply) =>
        HttpClientResponse.fromWeb(
          request,
          new Response(reply.body, {
            status: reply.status,
            headers: { "content-type": reply.type ?? "application/json" },
          }),
        ),
      ),
    );
  });
  return { snapshots, snapshotUrls, connections, client };
};

const collect = <A>(
  stream: Stream.Stream<A, never, HttpClient.HttpClient>,
  client: HttpClient.HttpClient,
) => {
  const seen: Array<A> = [];
  return stream.pipe(
    Stream.runForEach((value) => Effect.sync(() => seen.push(value))),
    Effect.provideService(HttpClient.HttpClient, client),
    Effect.as(seen),
  );
};

const URLS = { snapshot: "http://x/modes", events: "http://x/modes/events" };

describe("modesStreamAt", () => {
  it.effect("ends after one Unsupported on a stock server and never opens the stream", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: () => ({ status: 200, body: "<html></html>", type: "text/html" }),
        streams: [sse({ type: "ready" })],
      });
      const seen = yield* collect(modesStreamAt(URLS, NO_RETRY), served.client);
      expect(seen).toEqual([UNSUPPORTED]);
      expect(served.connections.count).toBe(0);
    }),
  );

  it.effect("applies a summary in place and reads the snapshot again for a mode change", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) => ({
          status: 200,
          body: modesBody({ roots: [root(THREAD, 2 + call, 0, 1 + call)] }),
        }),
        streams: [
          sse(
            { type: "summary", threadId: THREAD, summary: { active: 9, activeScripts: 3 } },
            { type: "changed", threadId: THREAD, enabled: true },
          ),
        ],
      });
      const seen: Array<ModesState> = yield* collect(modesStreamAt(URLS, NO_RETRY), served.client);
      const actives = seen.flatMap((state) =>
        state._tag === "Ready" ? [state.roots.get(THREAD)?.summary.active] : [],
      );
      // snapshot 2, the pushed 9, the changed event's snapshot 3, then the reconnect's snapshot 4
      expect(actives.slice(0, 3)).toEqual([2, 9, 3]);
      expect(served.snapshots.count).toBeGreaterThanOrEqual(2);
      const ready = seen.at(-1) as ReadyModes;
      expect(ready.epoch).toBe(1);
    }),
  );

  it.effect("does not read the snapshot again for a summary", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: () => ({ status: 200, body: modesBody() }),
        streams: [
          sse({ type: "summary", threadId: THREAD, summary: { active: 7, activeScripts: 0 } }),
        ],
      });
      yield* collect(modesStreamAt(URLS, NO_RETRY), served.client);
      // The first read and the reconnect's; the summary read nothing.
      expect(served.snapshots.count).toBe(2);
    }),
  );

  it.effect("keeps the last snapshot when a read fails after the first", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) =>
          call === 0
            ? { status: 200, body: modesBody() }
            : { status: 400, body: JSON.stringify({ error: "bad_request", message: "no" }) },
        streams: [sse({ type: "roles" })],
      });
      const seen = yield* collect(modesStreamAt(URLS, NO_RETRY), served.client);
      expect(seen.every((state) => state._tag === "Ready")).toBe(true);
      expect(seen.length).toBeGreaterThanOrEqual(2);
    }),
  );
});

describe("coalesceDirtyOps", () => {
  const wanted = ["mode", "summary", "tree"] as const;
  const run = (events: ReadonlyArray<OpsEvent>) =>
    Stream.runCollect(coalesceDirtyOps(Stream.fromIterable(events), wanted));

  it.effect("treats ready as a full reload even alongside changed events", () =>
    Effect.gen(function* () {
      expect(yield* run([{ type: "changed", sections: ["summary"] }, { type: "ready" }])).toEqual([
        { reload: true, sections: [] },
      ]);
      expect(yield* run([{ type: "ready" }, { type: "changed", sections: ["tree"] }])).toEqual([
        { reload: true, sections: [] },
      ]);
    }),
  );

  it.effect(
    "unions changed sections in wanted order, deduplicates, and ignores unwanted sections",
    () =>
      Effect.gen(function* () {
        expect(
          yield* run([
            { type: "changed", sections: ["tree", "burn"] },
            { type: "changed", sections: ["summary", "todos", "tree"] },
          ]),
        ).toEqual([{ reload: false, sections: ["summary", "tree"] }]);
        expect(yield* run([{ type: "changed", sections: ["burn", "todos"] }])).toEqual([]);
      }),
  );

  it.effect("emits nothing for an empty event stream", () =>
    Effect.gen(function* () {
      expect(yield* run([])).toEqual([]);
    }),
  );
});

describe("opsStreamAt", () => {
  const OPS_URLS = { snapshot: "http://x/ops", events: "http://x/events" };

  it.effect("reads once per burst of announced changes", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) => ({ status: 200, body: opsBody(call) }),
        streams: [sse({ type: "ready" }, { type: "changed", sections: ["summary", "tree"] })],
      });
      const seen: Array<OpsState> = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      const actives = seen.flatMap((state) =>
        state._tag === "Ok" ? [state.data.summary.active] : [],
      );
      // The first read, the coalesced batch, then the reconnect's.
      expect(actives).toEqual([0, 1, 2]);
    }),
  );

  const partialBody = (url: string, active: number) => {
    const sections = new URL(url).searchParams.get("sections")?.split(",") ?? [];
    return JSON.stringify({
      version: 1,
      ...(sections.includes("mode") ? { mode: { ...MODE, revision: 9 } } : {}),
      ...(sections.includes("summary") ? { summary: { active, activeScripts: 0 } } : {}),
      ...(sections.includes("tree") ? { tree: [{ ...NODE, title: "Renamed" }] } : {}),
    });
  };

  it.effect("reads only the announced sections and lays them over the snapshot it holds", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call, url) => ({
          status: 200,
          body: url.includes("sections=") ? partialBody(url, 7) : opsBody(call),
        }),
        streams: [sse({ type: "changed", sections: ["summary"] })],
      });
      const seen: Array<OpsState> = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      expect(served.snapshotUrls.slice(0, 2)).toEqual([
        "http://x/ops",
        "http://x/ops?sections=summary",
      ]);
      const partial = seen[1];
      if (partial?._tag !== "Ok") throw new Error("expected an Ok state");
      expect(partial.data.summary.active).toBe(7);
      expect(partial.data.mode).toEqual(MODE);
      expect(partial.data.tree[0]?.title).toBe("Coordinator");
    }),
  );

  it.effect("coalesces a burst of changed events into one partial read in wanted order", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call, url) => ({
          status: 200,
          body: url.includes("sections=") ? partialBody(url, 8) : opsBody(call),
        }),
        streams: [
          sse(
            { type: "changed", sections: ["tree"] },
            { type: "changed", sections: ["summary"] },
            { type: "changed", sections: ["tree"] },
          ),
        ],
      });
      const seen: Array<OpsState> = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      expect(served.snapshotUrls).toEqual([
        "http://x/ops",
        "http://x/ops?sections=summary,tree",
        "http://x/ops",
      ]);
      const partial = seen[1];
      if (partial?._tag !== "Ok") throw new Error("expected an Ok state");
      expect(partial.data.summary.active).toBe(8);
      expect(partial.data.tree[0]?.title).toBe("Renamed");
    }),
  );

  it.effect(
    "coalesces duplicate and distinct events arriving while a partial read is blocked",
    () =>
      Effect.gen(function* () {
        const encoder = new TextEncoder();
        const firstStarted = yield* Deferred.make<void>();
        const pushBurst = Promise.withResolvers<void>();
        const burstConsumed = Promise.withResolvers<void>();
        const gate = yield* Deferred.make<void>();
        let step = 0;
        const liveStream = new ReadableStream<Uint8Array>({
          async pull(ctrl) {
            if (step === 0) {
              step = 1;
              ctrl.enqueue(encoder.encode(sse({ type: "changed", sections: ["mode"] })));
              return;
            }
            if (step === 1) {
              step = 2;
              await pushBurst.promise;
              ctrl.enqueue(
                encoder.encode(
                  sse(
                    { type: "changed", sections: ["tree"] },
                    { type: "changed", sections: ["tree"] },
                    { type: "changed", sections: ["summary"] },
                    { type: "changed", sections: ["tree"] },
                    { type: "changed", sections: ["summary"] },
                  ),
                ),
              );
              return;
            }
            if (step === 2) {
              step = 3;
              ctrl.close();
              burstConsumed.resolve();
            }
          },
        });
        const served = serve({
          snapshotEffect: (call, url) =>
            url === "http://x/ops?sections=mode"
              ? Effect.gen(function* () {
                  yield* Deferred.succeed(firstStarted, undefined);
                  yield* Deferred.await(gate);
                  return { status: 200, body: partialBody(url, 4) };
                })
              : Effect.succeed({
                  status: 200,
                  body: url.includes("sections=") ? partialBody(url, 9) : opsBody(call),
                }),
          streams: [liveStream],
        });
        const fiber = yield* Effect.forkChild(
          collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client),
        );
        yield* Deferred.await(firstStarted);
        pushBurst.resolve();
        yield* Effect.promise(() => burstConsumed.promise);
        yield* Deferred.succeed(gate, undefined);
        const seen = yield* Fiber.join(fiber);
        expect(served.snapshotUrls).toEqual([
          "http://x/ops",
          "http://x/ops?sections=mode",
          "http://x/ops?sections=summary,tree",
          "http://x/ops",
        ]);
        const coalesced = seen[2];
        if (coalesced?._tag !== "Ok") throw new Error("expected coalesced Ok state");
        expect(coalesced.data.mode.revision).toBe(9);
        expect(coalesced.data.summary.active).toBe(9);
        expect(coalesced.data.tree[0]?.title).toBe("Renamed");
      }),
  );

  it.effect("emits the partial state and reconnects once when the stream closes mid-fetch", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      const served = serve({
        snapshotEffect: (call, url) =>
          url.includes("sections=")
            ? Effect.gen(function* () {
                yield* Deferred.succeed(started, undefined);
                yield* Deferred.await(gate);
                return { status: 200, body: partialBody(url, 7) };
              })
            : Effect.succeed({ status: 200, body: opsBody(call) }),
        streams: [sse({ type: "changed", sections: ["summary"] })],
      });
      const fiber = yield* Effect.forkChild(
        collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client),
      );
      yield* Deferred.await(started);
      yield* Deferred.succeed(gate, undefined);
      const seen = yield* Fiber.join(fiber);
      const actives = seen.flatMap((state) =>
        state._tag === "Ok" ? [state.data.summary.active] : [],
      );
      expect(actives).toEqual([0, 7, 2]);
      expect(served.connections.count).toBe(2);
      expect(served.snapshotUrls).toEqual([
        "http://x/ops",
        "http://x/ops?sections=summary",
        "http://x/ops",
      ]);
    }),
  );

  it.effect("interrupts an in-flight fetch cleanly and never reconnects on consumer cancel", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      let fetchInterrupted = false;
      const served = serve({
        snapshotEffect: (call, url) =>
          url.includes("sections=")
            ? Effect.gen(function* () {
                yield* Deferred.succeed(started, undefined);
                yield* Deferred.await(gate);
                return { status: 200, body: partialBody(url, 7) };
              }).pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    fetchInterrupted = true;
                  }),
                ),
              )
            : Effect.succeed({ status: 200, body: opsBody(call) }),
        streams: [sse({ type: "changed", sections: ["summary"] })],
      });
      const fiber = yield* Effect.forkChild(
        collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client),
      );
      yield* Deferred.await(started);
      yield* Fiber.interrupt(fiber);
      const exit = yield* Fiber.await(fiber);
      expect(Exit.hasInterrupts(exit)).toBe(true);
      expect(fetchInterrupted).toBe(true);
      expect(served.connections.count).toBe(1);
    }),
  );

  it.effect("merges several sections, and ignores sections the snapshot does not carry", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call, url) => ({
          status: 200,
          body: url.includes("sections=") ? partialBody(url, 5) : opsBody(call),
        }),
        streams: [
          sse(
            { type: "changed", sections: ["burn", "todos"] },
            { type: "changed", sections: ["tree", "burn", "mode"] },
          ),
        ],
      });
      const seen: Array<OpsState> = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      expect(served.snapshotUrls.slice(0, 2)).toEqual([
        "http://x/ops",
        "http://x/ops?sections=mode,tree",
      ]);
      const merged = seen[1];
      if (merged?._tag !== "Ok") throw new Error("expected an Ok state");
      expect(merged.data.mode.revision).toBe(9);
      expect(merged.data.tree[0]?.title).toBe("Renamed");
      expect(merged.data.summary.active).toBe(0);
    }),
  );

  it.effect("reads the whole snapshot on ready, and again after a reconnect", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) => ({ status: 200, body: opsBody(call) }),
        streams: [sse({ type: "ready" }), sse({ type: "ready" })],
      });
      yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      expect(served.snapshotUrls.every((url) => !url.includes("sections="))).toBe(true);
      expect(served.snapshotUrls.length).toBeGreaterThanOrEqual(3);
    }),
  );

  it.effect("keeps the held snapshot when a partial read fails", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call, url) =>
          url.includes("sections=")
            ? { status: 400, body: JSON.stringify({ error: "bad_request", message: "no" }) }
            : { status: 200, body: opsBody(call) },
        streams: [sse({ type: "changed", sections: ["summary"] })],
      });
      const seen: Array<OpsState> = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      const actives = seen.flatMap((state) =>
        state._tag === "Ok" ? [state.data.summary.active] : [],
      );
      expect(actives[0]).toBe(0);
      expect(actives[1]).toBe(0);
    }),
  );

  it.effect("reports a thread that is not part of an orchestration, and a stock server", () =>
    Effect.gen(function* () {
      const notFound = serve({
        snapshot: () => ({
          status: 404,
          body: JSON.stringify({ error: "thread_not_found", message: "Unknown thread." }),
        }),
        streams: [],
      });
      expect(yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), notFound.client)).toEqual([
        { _tag: "NotFound" },
      ]);
      const stock = serve({
        snapshot: () => ({ status: 404, body: "not found", type: "text/plain" }),
        streams: [],
      });
      expect(yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), stock.client)).toEqual([UNSUPPORTED]);
      expect(stock.connections.count).toBe(0);
    }),
  );
});

describe("putModeAt", () => {
  const put = (client: HttpClient.HttpClient, expectedRevision = 1) =>
    putModeAt("http://x/mode", { enabled: true, expectedRevision }).pipe(
      Effect.provideService(HttpClient.HttpClient, client),
    );

  it.effect("returns the mode the server stored", () =>
    Effect.gen(function* () {
      const result = yield* put(respond(200, JSON.stringify({ version: 1, mode: MODE })));
      expect(result).toMatchObject({ _tag: "Done", mode: { revision: 4, enabled: true } });
    }),
  );

  it.effect("reports a stale revision with the current one", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({ error: "stale", message: "Stale.", currentRevision: 7 });
      expect(yield* put(respond(409, body))).toEqual({ _tag: "Stale", currentRevision: 7 });
    }),
  );

  it.effect("relays a permanent 409 as a failure instead of a stale revision", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({
        error: "irreversible_mode",
        message: "Orchestration mode is one-way.",
        currentRevision: 4,
      });
      expect(yield* put(respond(409, body))).toEqual({
        _tag: "Failed",
        message: "Orchestration mode is one-way.",
      });
    }),
  );

  it.effect("relays a refusal and survives a transport failure", () =>
    Effect.gen(function* () {
      const refusal = JSON.stringify({
        error: "not_top_level",
        message: "Only top-level threads.",
      });
      expect(yield* put(respond(422, refusal))).toEqual({
        _tag: "Failed",
        message: "Only top-level threads.",
      });
      const broken = HttpClient.make(() => Effect.die(new Error("boom")));
      expect(yield* put(broken).pipe(Effect.exit)).toBeDefined();
    }),
  );
});

describe("putModeWithRetry", () => {
  it.effect("retries once with the revision the 409 named", () =>
    Effect.gen(function* () {
      const sent: Array<number> = [];
      const client = HttpClient.make((request) =>
        Effect.sync(() => {
          const body = JSON.parse(
            new TextDecoder().decode((request.body as { body: Uint8Array }).body),
          ) as { expectedRevision: number };
          sent.push(body.expectedRevision);
          return HttpClientResponse.fromWeb(
            request,
            body.expectedRevision === 7
              ? new Response(JSON.stringify({ version: 1, mode: MODE }), {
                  headers: { "content-type": "application/json" },
                })
              : new Response(
                  JSON.stringify({ error: "stale", message: "Stale.", currentRevision: 7 }),
                  { status: 409, headers: { "content-type": "application/json" } },
                ),
          );
        }),
      );
      const result = yield* putModeWithRetry("http://x/mode", {
        enabled: true,
        expectedRevision: 1,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(sent).toEqual([1, 7]);
      expect(result._tag).toBe("Done");
    }),
  );

  it.effect("never retries a permanent 409", () =>
    Effect.gen(function* () {
      let calls = 0;
      const client = HttpClient.make((request) => {
        calls += 1;
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response(
              JSON.stringify({
                error: "irreversible_mode",
                message: "One-way.",
                currentRevision: 5,
              }),
              { status: 409, headers: { "content-type": "application/json" } },
            ),
          ),
        );
      });
      const result = yield* putModeWithRetry("http://x/mode", {
        enabled: false,
        expectedRevision: 1,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(calls).toBe(1);
      expect(result).toEqual({ _tag: "Failed", message: "One-way." });
    }),
  );

  it.effect("gives up after one retry", () =>
    Effect.gen(function* () {
      let calls = 0;
      const client = HttpClient.make((request) => {
        calls += 1;
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response(
              JSON.stringify({ error: "stale", message: "Stale.", currentRevision: 9 }),
              {
                status: 409,
                headers: { "content-type": "application/json" },
              },
            ),
          ),
        );
      });
      const result = yield* putModeWithRetry("http://x/mode", {
        enabled: false,
        expectedRevision: 1,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(calls).toBe(2);
      expect(result._tag).toBe("Stale");
    }),
  );
});

const decodeOps = Schema.decodeUnknownSync(OpsResponse);
const decodeOpsPartial = Schema.decodeUnknownSync(OpsPartialResponse);
const decodeRole = Schema.decodeUnknownSync(RoleConfigView);
const decodeRootRoles = Schema.decodeUnknownSync(RootRoles);
const decodeCooldown = Schema.decodeUnknownSync(CooldownView);

const ENTRY = { providerInstanceId: "codex", model: "gpt-6.2-sol" };

const ROLE_CONFIG = {
  slug: "reviewer",
  label: "Reviewer",
  kind: "core",
  glyph: "scan-eye",
  tint: "amber",
  inheritsFrom: null,
  upstreamRole: "review",
  chain: [
    { ...ENTRY, options: [{ id: "effort", value: "high" }] },
    { ...ENTRY, disabled: true },
  ],
  effectiveChain: [{ entry: ENTRY, from: "reviewer", inherited: false }],
  overridden: false,
  rootChain: null,
  rootRevision: 0,
  maxConcurrent: null,
  poolName: null,
  canDelegate: false,
  batchCompletions: false,
  sortKey: 0,
  revision: 3,
  guidelines: { bytes: 0, sources: [], revision: 0 },
};

const SHARED = { global: { bytes: 0, revision: 0 }, root: { bytes: 0, revision: 0 } };

const ROUTE = {
  roleSlug: "reviewer",
  via: "reviewer",
  entryIndex: 1,
  target: { ...ENTRY, effort: "high" },
  skipped: [
    {
      entry: { providerInstanceId: "claude", model: "opus" },
      from: "reviewer",
      reason: "usage_exhausted",
      until: "2026-12-04T14:20:00.000Z",
    },
  ],
};

const COOLDOWN = {
  providerInstanceId: "claude",
  model: "*",
  reason: "usage_limit",
  sourceThreadId: null,
  detail: null,
  startedAt: "2026-12-04T10:00:00.000Z",
  until: "2026-12-04T15:00:00.000Z",
};

const ROOT_ROLES = {
  roles: [ROLE_CONFIG],
  routes: { reviewer: ROUTE },
  cooldowns: [COOLDOWN],
  shared: SHARED,
};

const BURN = {
  version: 1,
  computedAt: "2026-12-04T10:00:00.000Z",
  total: { tokens: 100, unknownThreads: 1, threads: 3 },
  byModel: [
    { providerInstanceId: null, driver: null, model: null, tokens: 0, threads: 1, unknown: true },
  ],
  byRole: [{ roleSlug: null, isRoot: true, tokens: 100, threads: 1, unknown: false }],
  scripts: { tokens: 0, unknown: false, threads: 0 },
};

const decodeOpsSync = Schema.decodeUnknownSync(OpsResponse as never) as (value: unknown) => {
  readonly mode: { readonly unassignedCanDelegate?: boolean | undefined };
};
const decodeRoleSync = Schema.decodeUnknownSync(RoleConfigView as never) as (value: unknown) => {
  readonly canDelegate?: boolean | undefined;
  readonly batchCompletions?: boolean | undefined;
};
const decodeRootRolesSync = Schema.decodeUnknownSync(RootRoles as never) as (value: unknown) => {
  readonly roles: ReadonlyArray<{
    readonly canDelegate?: boolean | undefined;
    readonly batchCompletions?: boolean | undefined;
  }>;
};

describe("phase 2 wire schemas", () => {
  const decodes = <S extends Schema.Top>(schema: S, value: unknown) =>
    Schema.decodeUnknownOption(schema as never)(value)._tag === "Some";

  it("accepts the locked role, route, cooldown and burn shapes", () => {
    expect(decodes(RoleConfigView, ROLE_CONFIG)).toBe(true);
    expect(decodes(RoleRoute, ROUTE)).toBe(true);
    expect(decodes(CooldownView, COOLDOWN)).toBe(true);
    expect(decodes(RootRoles, ROOT_ROLES)).toBe(true);
    expect(decodes(TreeBurn, BURN)).toBe(true);
  });

  it("still decodes a v1 roles snapshot from a server without guidelines", () => {
    const { guidelines: _guidelines, ...legacyRole } = ROLE_CONFIG;
    const { shared: _shared, ...legacyRoles } = ROOT_ROLES;
    const decoded = decodeRootRoles({ ...legacyRoles, roles: [legacyRole] });
    expect(decoded.shared).toBeUndefined();
    expect(decoded.roles[0]?.guidelines).toBeUndefined();
    const base = { version: 1, mode: MODE, summary: { active: 0, activeScripts: 0 }, tree: [NODE] };
    expect(decodes(OpsResponse, { ...base, roles: { ...legacyRoles, roles: [legacyRole] } })).toBe(
      true,
    );
    expect(decodes(RoleConfigView, { ...ROLE_CONFIG, guidelines: { bytes: 0, sources: [] } })).toBe(
      false,
    );
  });

  it("decodes a pre-delegation server's mode and roles, leaving the settings unset", () => {
    const { unassignedCanDelegate: _unassigned, ...oldMode } = MODE;
    const {
      canDelegate: _canDelegate,
      batchCompletions: _batchCompletions,
      ...oldRole
    } = ROLE_CONFIG;
    const base = { version: 1, summary: { active: 0, activeScripts: 0 }, tree: [NODE] };
    expect(decodeOpsSync({ ...base, mode: oldMode }).mode.unassignedCanDelegate).toBeUndefined();
    expect(decodeRoleSync(oldRole).canDelegate).toBeUndefined();
    expect(decodeRoleSync(oldRole).batchCompletions).toBeUndefined();
    expect(decodeRoleSync({ ...oldRole, slug: "lead" }).canDelegate).toBeUndefined();
    expect(decodeRoleSync({ ...oldRole, canDelegate: true }).canDelegate).toBe(true);
    expect(decodeRoleSync({ ...oldRole, batchCompletions: true }).batchCompletions).toBe(true);
    expect(decodeRoleSync(ROLE_CONFIG).batchCompletions).toBe(false);
    const roots = decodeRootRolesSync({ ...ROOT_ROLES, roles: [oldRole, ROLE_CONFIG] });
    expect(roots.roles.map((role) => role.canDelegate)).toEqual([undefined, false]);
    expect(roots.roles.map((role) => role.batchCompletions)).toEqual([undefined, false]);
  });

  it("refuses values outside the closed sets", () => {
    expect(decodes(RoleConfigView, { ...ROLE_CONFIG, glyph: "rocket-x" })).toBe(false);
    expect(decodes(RoleConfigView, { ...ROLE_CONFIG, inheritsFrom: "lead" })).toBe(false);
    expect(
      decodes(RoleRoute, { ...ROUTE, skipped: [{ ...ROUTE.skipped[0], reason: "nope" }] }),
    ).toBe(false);
    expect(decodes(CooldownView, { ...COOLDOWN, reason: "bored" })).toBe(false);
    expect(
      decodes(RoleConfigView, {
        ...ROLE_CONFIG,
        chain: [{ ...ENTRY, options: [{ id: "x", value: { nested: true } }] }],
      }),
    ).toBe(false);
  });

  it("reads roles and burn as optional ops sections and route as an optional node field", () => {
    const base = { version: 1, mode: MODE, summary: { active: 0, activeScripts: 0 }, tree: [NODE] };
    expect(decodes(OpsResponse, base)).toBe(true);
    expect(decodes(OpsResponse, { ...base, roles: ROOT_ROLES, burn: BURN })).toBe(true);
    expect(decodes(OpsPartialResponse, { version: 1, burn: BURN })).toBe(true);
    expect(decodes(TreeNode, { ...NODE, route: ROUTE })).toBe(true);
    expect(decodes(TreeNode, { ...NODE, route: null })).toBe(true);
    expect(decodes(TreeNode, { ...NODE, route: { ...ROUTE, entryIndex: 1.5 } })).toBe(false);
  });
});

describe("mergeOps with roles and burn", () => {
  const current = decodeOps({
    version: 1,
    mode: MODE,
    summary: { active: 1, activeScripts: 0 },
    tree: [NODE],
    roles: ROOT_ROLES,
  });

  it("keeps held roles when a partial names only the tree, and adds burn when it arrives", () => {
    const withTree = mergeOps(current, { version: 1, tree: [] });
    expect(withTree.roles).toBe(current.roles);
    expect(withTree.burn).toBeUndefined();
    const withBurn = mergeOps(withTree, decodeOpsPartial({ version: 1, burn: BURN }));
    expect(withBurn.burn?.total.tokens).toBe(100);
    expect(withBurn.roles).toBe(current.roles);
    expect(withBurn.tree).toEqual([]);
  });

  it("replaces roles from a roles-only partial and omits absent sections", () => {
    const next = mergeOps(
      current,
      decodeOpsPartial({
        version: 1,
        roles: { ...ROOT_ROLES, cooldowns: [] },
      }),
    );
    expect(next.roles?.cooldowns).toEqual([]);
    expect("burn" in next).toBe(false);
    const { roles: _roles, ...withoutRoles } = current;
    const bare = mergeOps(withoutRoles, { version: 1 });
    expect("roles" in bare).toBe(false);
  });
});

describe("promotion in ops", () => {
  const base = { version: 1, mode: MODE, summary: { active: 0, activeScripts: 0 }, tree: [NODE] };
  const stopping = { state: "stopping", updatedAt: "2026-12-06T10:00:00.000Z" };

  it("decodes a server that predates promotion and one that reports it", () => {
    expect(decodeOps(base).promotion).toBeUndefined();
    expect(decodeOps({ ...base, promotion: stopping }).promotion).toEqual(stopping);
    expect(decodeOpsPartial({ version: 1, promotion: stopping }).promotion).toEqual(stopping);
    expect(() => decodeOps({ ...base, promotion: { ...stopping, state: "nope" } })).toThrow();
    const mode = Schema.decodeUnknownSync(ModeResponse);
    expect(mode({ version: 1, mode: MODE }).promotion).toBeUndefined();
    expect(mode({ version: 1, mode: MODE, promotion: stopping }).promotion).toEqual(stopping);
  });

  it("holds the promotion across partials that omit it and replaces it when named", () => {
    const held = mergeOps(decodeOps(base), decodeOpsPartial({ version: 1, promotion: stopping }));
    expect(held.promotion).toEqual(stopping);
    expect(mergeOps(held, { version: 1, tree: [] }).promotion).toBe(held.promotion);
    const notified = { ...stopping, state: "notified" };
    expect(mergeOps(held, decodeOpsPartial({ version: 1, promotion: notified })).promotion).toEqual(
      notified,
    );
    expect("promotion" in mergeOps(decodeOps(base), { version: 1 })).toBe(false);
  });
});

describe("opsStreamAt with roles and burn", () => {
  const OPS_URLS = { snapshot: "http://x/ops", events: "http://x/events" };
  const sectionsOf = (url: string) => new URL(url).searchParams.get("sections")?.split(",") ?? null;
  const body = (url: string) => {
    const sections = sectionsOf(url);
    const wants = (name: string) => sections === null || sections.includes(name);
    return JSON.stringify({
      version: 1,
      ...(wants("mode") ? { mode: MODE } : {}),
      ...(wants("summary") ? { summary: { active: 0, activeScripts: 0 } } : {}),
      ...(wants("tree") ? { tree: [NODE] } : {}),
      ...(wants("roles") ? { roles: ROOT_ROLES } : {}),
      ...(wants("burn") ? { burn: BURN } : {}),
    });
  };

  it("names every wanted section on the snapshot and refetches only wanted ones on an event", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (_call, url) => ({ status: 200, body: body(url) }),
        streams: [sse({ type: "changed", sections: ["roles", "burn"] })],
      });
      const seen: Array<OpsState> = yield* collect(
        opsStreamAt(OPS_URLS, NO_RETRY, DOCK_SECTIONS),
        served.client,
      );
      expect(served.snapshotUrls[0]).toBe(
        "http://x/ops?sections=mode,summary,tree,roles,todos,holds,flags,achat",
      );
      expect(served.snapshotUrls).toContain("http://x/ops?sections=roles");
      expect(served.snapshotUrls.some((url) => sectionsOf(url)?.includes("burn") === true)).toBe(
        false,
      );
      const first = seen[0];
      expect(first?._tag === "Ok" && first.data.roles?.cooldowns).toHaveLength(1);
    }).pipe(Effect.runPromise));

  it("adds burn only when asked for it", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (_call, url) => ({ status: 200, body: body(url) }),
        streams: [sse({ type: "changed", sections: ["burn", "roles"] })],
      });
      const seen: Array<OpsState> = yield* collect(
        opsStreamAt(OPS_URLS, NO_RETRY, BURN_SECTIONS),
        served.client,
      );
      expect(served.snapshotUrls[0]).toBe("http://x/ops?sections=mode,summary,tree,burn");
      expect(served.snapshotUrls).toContain("http://x/ops?sections=burn");
      const last = seen.at(-1);
      expect(last?._tag === "Ok" && last.data.burn?.total.threads).toBe(3);
      expect(last?._tag === "Ok" && last.data.roles).toBeUndefined();
    }).pipe(Effect.runPromise));

  it("lists every mergeable section", () => {
    expect([...SNAPSHOT_SECTIONS]).toEqual(["mode", "summary", "tree", "roles", "burn"]);
  });
});

describe("role mutations", () => {
  const request = (status: number, body: unknown) => {
    const seen: Array<{ method: string; url: string; body: string }> = [];
    const client = HttpClient.make((req) =>
      Effect.sync(() => {
        const text = req.body._tag === "Uint8Array" ? new TextDecoder().decode(req.body.body) : "";
        seen.push({ method: req.method, url: req.url, body: text });
        return HttpClientResponse.fromWeb(
          req,
          new Response(JSON.stringify(body), {
            status,
            headers: { "content-type": "application/json" },
          }),
        );
      }),
    );
    return { seen, client };
  };

  it.effect("puts a role and decodes the saved view", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, { version: 1, role: ROLE_CONFIG });
      const result = yield* putRoleAt("http://x/roles/reviewer", {
        chain: [ENTRY],
        expectedRevision: 3,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(result._tag).toBe("Done");
      expect(seen[0]?.method).toBe("PUT");
      expect(JSON.parse(seen[0]!.body)).toEqual({ chain: [ENTRY], expectedRevision: 3 });
    }),
  );

  it.effect("reads a 409 as Stale with the current revision and a 422 as Failed", () =>
    Effect.gen(function* () {
      const stale = request(409, { error: "stale", message: "Stale.", currentRevision: 8 });
      expect(
        yield* putRoleAt("http://x/r", { chain: [], expectedRevision: 1 }).pipe(
          Effect.provideService(HttpClient.HttpClient, stale.client),
        ),
      ).toEqual({ _tag: "Stale", currentRevision: 8 });
      const bad = request(422, { error: "bad_request", message: "chain: too long" });
      expect(
        yield* putRoleAt("http://x/r", { chain: [], expectedRevision: 1 }).pipe(
          Effect.provideService(HttpClient.HttpClient, bad.client),
        ),
      ).toEqual({ _tag: "Failed", message: "chain: too long" });
    }),
  );

  it.effect("sends a null chain to remove a root override and DELETEs a cooldown", () =>
    Effect.gen(function* () {
      const override = request(200, { version: 1, overridden: false, revision: 5 });
      yield* putRootOverrideAt("http://x/threads/t/roles/reviewer", {
        chain: null,
        expectedRevision: 4,
      }).pipe(Effect.provideService(HttpClient.HttpClient, override.client));
      expect(JSON.parse(override.seen[0]!.body)).toEqual({ chain: null, expectedRevision: 4 });
      const cooldown = request(200, { version: 1, deleted: true });
      const result = yield* deleteCooldownAt("http://x/cooldowns/codex/gpt%2F6").pipe(
        Effect.provideService(HttpClient.HttpClient, cooldown.client),
      );
      expect(result).toEqual({ _tag: "Done", value: { version: 1, deleted: true } });
      expect(cooldown.seen[0]).toMatchObject({
        method: "DELETE",
        url: "http://x/cooldowns/codex/gpt%2F6",
      });
    }),
  );

  describe("saveRebased", () => {
    const FRESH_CHAIN = [ENTRY, { providerInstanceId: "claude", model: "opus" }];
    const freshRoles = (chain: ReadonlyArray<object>) => ({
      version: 1,
      roles: {
        roles: [{ ...ROLE_CONFIG, chain, revision: 9 }],
        routes: {},
        cooldowns: [],
        shared: SHARED,
      },
    });

    const run = (
      staleFirst: boolean,
      opsBody: unknown,
      rebase: (fresh: RootRoles) => string | null,
    ) => {
      const reads: Array<string> = [];
      const sent: Array<string> = [];
      const client = HttpClient.make((req) =>
        Effect.sync(() => {
          reads.push(req.url);
          return HttpClientResponse.fromWeb(
            req,
            new Response(JSON.stringify(opsBody), {
              status: 200,
              headers: { "content-type": "application/json" },
            }),
          );
        }),
      );
      const effect = saveRebased({
        opsUrl: "http://x/threads/t/ops",
        first: "stale-write",
        send: (write: string) =>
          Effect.sync(() => {
            sent.push(write);
            return write === "stale-write" && staleFirst
              ? ({ _tag: "Stale", currentRevision: 9 } as const)
              : ({ _tag: "Done", value: write } as const);
          }),
        rebase,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      return { effect, reads, sent };
    };

    it.effect("reads fresh roles on a 409 and sends only the rebased write, marked retried", () =>
      Effect.gen(function* () {
        const { effect, reads, sent } = run(
          true,
          freshRoles(FRESH_CHAIN),
          (fresh) => `rebased:${fresh.roles[0]?.chain.length}`,
        );
        const result = yield* effect;
        expect(reads).toEqual(["http://x/threads/t/ops?sections=roles"]);
        expect(sent).toEqual(["stale-write", "rebased:2"]);
        expect(result).toEqual({ _tag: "Done", value: "rebased:2", retried: true });
      }),
    );

    it.effect("keeps the Stale and sends nothing more when the edit no longer applies", () =>
      Effect.gen(function* () {
        const { effect, sent } = run(true, freshRoles(FRESH_CHAIN), () => null);
        const result = yield* effect;
        expect(sent).toEqual(["stale-write"]);
        expect(result).toEqual({ _tag: "Stale", currentRevision: 9 });
      }),
    );

    it.effect("keeps the Stale when the fresh roles cannot be read", () =>
      Effect.gen(function* () {
        const { effect, reads, sent } = run(true, { version: 1 }, () => "never");
        const result = yield* effect;
        expect(reads).toHaveLength(1);
        expect(sent).toEqual(["stale-write"]);
        expect(result._tag).toBe("Stale");
      }),
    );

    it.effect("does not read or retry when the first write lands", () =>
      Effect.gen(function* () {
        const { effect, reads, sent } = run(false, freshRoles(FRESH_CHAIN), () => "never");
        const result = yield* effect;
        expect(reads).toEqual([]);
        expect(sent).toEqual(["stale-write"]);
        expect(result).toEqual({ _tag: "Done", value: "stale-write" });
      }),
    );
  });
});

describe("limits ordering and used-by", () => {
  const role = (
    slug: string,
    kind: "core" | "preset",
    chain: ReadonlyArray<string>,
    label = slug,
  ) =>
    decodeRole({
      ...ROLE_CONFIG,
      slug,
      label,
      kind,
      chain: [],
      effectiveChain: chain.map((id) => ({
        entry: { providerInstanceId: id, model: "m" },
        from: slug,
        inherited: false,
      })),
    });
  const instance = (instanceId: string, displayName: string, enabled = true) => ({
    instanceId,
    displayName,
    enabled,
  });
  const instances = [
    instance("zeta", "Zeta"),
    instance("claude", "Claude"),
    instance("alpha", "Alpha"),
    instance("codex", "Codex"),
    instance("old", "Old", false),
  ];

  it("puts core chain instances first in chain order, then the rest by name, disabled apart", () => {
    const roles = [
      role("implementer", "core", ["codex", "claude"]),
      role("reviewer", "core", ["claude", "zeta"]),
      role("tester", "preset", ["alpha"]),
    ];
    const ordered = orderInstances(instances, roles);
    expect(ordered.enabled.map((entry) => entry.instanceId)).toEqual([
      "codex",
      "claude",
      "zeta",
      "alpha",
    ]);
    expect(ordered.disabled.map((entry) => entry.instanceId)).toEqual(["old"]);
  });

  it("falls back to name order without roles", () => {
    expect(orderInstances(instances, []).enabled.map((entry) => entry.displayName)).toEqual([
      "Alpha",
      "Claude",
      "Codex",
      "Zeta",
    ]);
  });

  it("derives the used-by line from effective chains, skipping disabled entries", () => {
    const disabledFirst = decodeRole({
      ...ROLE_CONFIG,
      slug: "tester",
      label: "Tester",
      kind: "preset",
      effectiveChain: [
        {
          entry: { providerInstanceId: "codex", model: "m", disabled: true },
          from: "tester",
          inherited: false,
        },
        { entry: { providerInstanceId: "claude", model: "m" }, from: "tester", inherited: false },
      ],
    });
    const roles = [
      role("reviewer", "core", ["claude", "codex"], "Reviewer"),
      role("implementer", "core", ["x", "y", "codex"], "Implementer"),
      disabledFirst,
    ];
    expect(usedByText(usedByInstance("codex", roles))).toBe(
      "Reviewer (fallback 1), Implementer (fallback 2)",
    );
    expect(usedByText(usedByInstance("claude", roles))).toBe(
      "Reviewer (primary), Tester (fallback 1)",
    );
    expect(usedByInstance("nobody", roles)).toEqual([]);
  });
});

describe("cooldown timing", () => {
  const NOW = Date.parse("2026-12-04T12:00:00.000Z");
  const at = (minutes: number) => new Date(NOW + minutes * 60_000).toISOString();
  const cooldown = (model: string, until: string) => decodeCooldown({ ...COOLDOWN, model, until });

  it("formats the remaining time with a one minute floor", () => {
    expect(formatRemaining(at(38), NOW)).toBe("38m");
    expect(formatRemaining(at(0.2), NOW)).toBe("1m");
    expect(formatRemaining(at(60), NOW)).toBe("1h");
    expect(formatRemaining(at(125), NOW)).toBe("2h 5m");
  });

  it("matches a model's cooldown or a whole-instance one, and drops expired ones", () => {
    const list = [cooldown("*", at(5)), cooldown("opus", at(-1))];
    expect(cooldownFor(list, "claude", "anything", NOW)?.model).toBe("*");
    expect(cooldownFor([cooldown("opus", at(-1))], "claude", "opus", NOW)).toBeUndefined();
    expect(cooldownFor(list, "codex", "anything", NOW)).toBeUndefined();
  });

  it("picks the longest blocking cooldown whatever the list order", () => {
    const list = [cooldown("*", at(12)), cooldown("opus", at(40)), cooldown("sonnet", at(90))];
    expect(blockingCooldowns(list, "claude", "opus", NOW).map((row) => row.until)).toEqual([
      at(40),
      at(12),
    ]);
    expect(cooldownFor(list, "claude", "opus", NOW)?.until).toBe(at(40));
  });
});

describe("readyModes cooldowns", () => {
  const COOLED = [decodeCooldown({ ...COOLDOWN, model: "*" })];
  const response = (over: Partial<Record<keyof ModesResponse, unknown>> = {}) =>
    JSON.parse(modesBody(over)) as ModesResponse;

  it("reads a snapshot without the key as no cooldowns", () => {
    expect(readyModes(response(), null).cooldowns).toEqual([]);
  });

  it("keeps the array identity while the list is unchanged", () => {
    const first = readyModes(response({ cooldowns: COOLED }), null);
    const again = readyModes(response({ cooldowns: structuredClone(COOLED) }), first);
    expect(again.cooldowns).toBe(first.cooldowns);
  });

  it("returns a new array when a cooldown changes", () => {
    const first = readyModes(response({ cooldowns: COOLED }), null);
    const later = [{ ...COOLED[0]!, until: "2099-01-01T00:00:00.000Z" }];
    const next = readyModes(response({ cooldowns: later }), first);
    expect(next.cooldowns).not.toBe(first.cooldowns);
    expect(next.cooldowns).toEqual(later);
  });
});

const TODO = {
  threadId: THREAD,
  id: "ship-it",
  title: "Ship it",
  status: "pending",
  front: { state: "parked", why: "waiting", unparkCondition: "when green" },
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: THREAD,
  checklist: [{ id: "a", text: "step", done: true }],
  journal: [{ at: "2026-12-04T10:00:00.000Z", by: "agent", text: "started" }],
  sortKey: 1,
  revision: 3,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:00:00.000Z",
  closedAt: null,
  closedBy: null,
  handedUpFrom: null,
};

const FLAG = {
  threadId: THREAD,
  kind: "needs_recheck",
  episode: "boot-1",
  detail: { todoId: "ship-it", message: "watch lost" },
  raisedAt: "2026-12-04T10:00:00.000Z",
};

const HOLDS = {
  total: 2,
  running: [
    {
      id: "h1",
      section: "running",
      kind: "script_run",
      title: "Script",
      detail: null,
      threadId: null,
      scriptRunId: "run-1",
    },
  ],
  waiting: [
    {
      id: "h2",
      section: "waiting",
      kind: "flag",
      title: "Recheck",
      detail: null,
      threadId: THREAD,
      flagKind: "needs_recheck",
      flagEpisode: "boot-1",
      needsRecheck: true,
    },
  ],
};

describe("phase 3 wire schemas", () => {
  const decodes = <S extends Schema.Top>(schema: S, value: unknown) =>
    Schema.decodeUnknownOption(schema as never)(value)._tag === "Some";

  it("decodes todos, flags, holds and a summary with holds", () => {
    expect(decodes(TodoItem, TODO)).toBe(true);
    expect(decodes(TodoItem, { ...TODO, needsRecheck: true })).toBe(true);
    expect(decodes(TodoItem, { ...TODO, needsRecheck: false })).toBe(false);
    expect(decodes(TodoItem, { ...TODO, id: "Bad Id" })).toBe(false);
    expect(decodes(TodoItem, { ...TODO, status: "open" })).toBe(false);
    expect(decodes(FlagView, FLAG)).toBe(true);
    expect(decodes(FlagView, { ...FLAG, kind: "other" })).toBe(false);
    expect(decodes(HoldsView, HOLDS)).toBe(true);
    expect(decodes(TreeNode, { ...NODE, flags: [{ kind: "needs_recheck" }] })).toBe(true);
    const bloatNode = {
      ...NODE,
      flags: [{ kind: "worker_bloat", tokens: 412_000, items: 183 }],
    };
    const bloatFlag = {
      ...FLAG,
      kind: "worker_bloat",
      episode: "b1",
      detail: { tokens: 412_000, items: 183, message: "412k tokens · 183 items" },
    };
    expect(decodes(TreeNode, bloatNode)).toBe(true);
    expect(decodes(TreeNode, { ...NODE, flags: [{ kind: "worker_bloat", items: 1.5 }] })).toBe(
      false,
    );
    expect(decodes(FlagView, bloatFlag)).toBe(true);
    const ops = decodeOps({
      version: 1,
      mode: MODE,
      summary: { active: 0, activeScripts: 0, holds: 4 },
      tree: [bloatNode],
      flags: [bloatFlag],
    });
    expect(ops.summary.holds).toBe(4);
    expect(ops.tree[0]?.flags[0]).toEqual({ kind: "worker_bloat", tokens: 412_000, items: 183 });
    expect(ops.flags?.[0]?.detail).toEqual({
      tokens: 412_000,
      items: 183,
      message: "412k tokens · 183 items",
    });
  });
});

describe("identity across ops reads", () => {
  const OPS_URLS = { snapshot: "http://x/ops", events: "http://x/events" };
  const tree = (count: number, over: Record<number, object> = {}) =>
    Array.from({ length: count }, (_, index) => ({
      ...NODE,
      threadId: `thread-${index}`,
      parentThreadId: index === 0 ? null : "thread-0",
      depth: index === 0 ? 0 : 1,
      title: `Node ${index}`,
      todo: { id: `todo-${index}`, title: "Work", status: "open" },
      flags: [{ kind: "needs_recheck" }],
      ...over[index],
    }));
  const ops = (nodes: ReadonlyArray<object>) =>
    decodeOps({
      version: 1,
      mode: MODE,
      summary: { active: 1, activeScripts: 0 },
      tree: nodes,
      todos: [TODO],
      holds: HOLDS,
      flags: [FLAG],
    });

  it.effect("emits once for two identical reads", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: () => ({ status: 200, body: JSON.stringify(ops(tree(3))) }),
        streams: [sse({ type: "changed", sections: ["tree"] }, { type: "ready" })],
      });
      const seen = yield* collect(opsStreamAt(OPS_URLS, NO_RETRY), served.client);
      // The first read, the announced tree read, then the reconnect's read.
      expect(served.snapshots.count).toBe(3);
      expect(seen).toHaveLength(1);
    }),
  );

  it("keeps the other 199 node objects when one of 200 changes", () => {
    const current = ops(tree(200));
    const next = mergeOps(
      current,
      decodeOpsPartial({ version: 1, tree: tree(200, { 7: { title: "Renamed" } }) }),
    );
    expect(next).not.toBe(current);
    expect(next.tree).not.toBe(current.tree);
    expect(next.tree[7]?.title).toBe("Renamed");
    expect(next.tree.filter((node, index) => node === current.tree[index])).toHaveLength(199);
    expect(next.summary).toBe(current.summary);
  });

  it("returns the held snapshot when every section reads the same", () => {
    const current = ops(tree(200));
    const same = decodeOpsPartial({
      version: 1,
      mode: MODE,
      summary: { active: 1, activeScripts: 0 },
      tree: tree(200),
      todos: [TODO],
      holds: HOLDS,
      flags: [FLAG],
    });
    expect(mergeOps(current, same)).toBe(current);
  });

  it("keeps the tree section when only holds change", () => {
    const current = ops(tree(5));
    const next = mergeOps(
      current,
      decodeOpsPartial({
        version: 1,
        tree: tree(5),
        holds: { total: 0, running: [], waiting: [] },
      }),
    );
    expect(next).not.toBe(current);
    expect(next.tree).toBe(current.tree);
    expect(next.holds?.total).toBe(0);
    expect(next.todos).toBe(current.todos);
  });

  it("drops the node a read no longer names", () => {
    const current = ops(tree(3));
    const next = mergeOps(current, decodeOpsPartial({ version: 1, tree: tree(2) }));
    expect(next.tree).toHaveLength(2);
    expect(next.tree[0]).toBe(current.tree[0]);
  });
});

describe("mergeOps with todos, holds and flags", () => {
  const current = decodeOps({
    version: 1,
    mode: MODE,
    summary: { active: 1, activeScripts: 0 },
    tree: [NODE],
    todos: [TODO],
    holds: HOLDS,
    flags: [FLAG],
  });

  it("keeps held sections a partial does not name and replaces the ones it does", () => {
    const withTree = mergeOps(current, { version: 1, tree: [] });
    expect(withTree.todos).toBe(current.todos);
    expect(withTree.holds).toBe(current.holds);
    expect(withTree.flags).toBe(current.flags);
    const next = mergeOps(
      current,
      decodeOpsPartial({
        version: 1,
        todos: [],
        holds: { total: 0, running: [], waiting: [] },
        flags: [],
      }),
    );
    expect(next.todos).toEqual([]);
    expect(next.holds?.total).toBe(0);
    expect(next.flags).toEqual([]);
  });

  it("keeps held undelivered notes a partial does not name and replaces them when it does", () => {
    const note = {
      threadId: THREAD,
      todoId: "ship-it",
      title: "Ship it",
      fromRevision: 3,
      attempts: 2,
      error: "offline",
    };
    const held = mergeOps(current, decodeOpsPartial({ version: 1, undelivered: [note] }));
    expect(held.undelivered).toEqual([note]);
    expect(mergeOps(held, { version: 1, tree: [] }).undelivered).toBe(held.undelivered);
    expect(mergeOps(held, decodeOpsPartial({ version: 1, todos: [] })).undelivered).toBe(
      held.undelivered,
    );
    expect(mergeOps(held, decodeOpsPartial({ version: 1, undelivered: [] })).undelivered).toEqual(
      [],
    );
  });

  it("leaves the sections out until one arrives", () => {
    const bare = mergeOps(decodeOps({ ...JSON.parse(opsBody(0)) }), { version: 1 });
    expect("undelivered" in bare).toBe(false);
    expect("todos" in bare).toBe(false);
    expect("holds" in bare).toBe(false);
    expect("flags" in bare).toBe(false);
    expect("achat" in bare).toBe(false);
  });

  it("carries achat across unrelated partials and clears it when an explicit null arrives", () => {
    const binding = {
      identity: "@umceko/sunrise",
      api: "https://chat.example.com",
      listenerEnabled: true,
      listenerState: "on" as const,
      blockedDetail: null,
      storageHosts: ["files.example.com"],
      boundAt: "2026-12-04T12:00:00.000Z",
      revision: 3,
    };
    const bound = mergeOps(current, decodeOpsPartial({ version: 1, achat: binding }));
    expect(bound.achat).toEqual(binding);
    expect(mergeOps(bound, { version: 1, tree: [] }).achat).toBe(bound.achat);
    const unbound = mergeOps(bound, decodeOpsPartial({ version: 1, achat: null }));
    expect(unbound.achat).toBeNull();
  });

  it("asks the dock for todos, holds, flags and achat, never questions", () => {
    expect(DOCK_SECTIONS).toEqual([
      "mode",
      "summary",
      "tree",
      "roles",
      "todos",
      "holds",
      "flags",
      "achat",
    ]);
  });

  it("decodes a tree node from an older server without the question fields", () => {
    const decoded = decodeOps({
      version: 1,
      mode: MODE,
      summary: { active: 1, activeScripts: 0 },
      tree: [NODE],
    });
    expect(decoded.tree[0]?.pendingRequestKind).toBeUndefined();
    expect(decoded.tree[0]?.openQuestion).toBeUndefined();
    expect(decoded.tree[0]?.questionsToAnswer).toBeUndefined();
  });
});

describe("summary holds", () => {
  const ready = readyOf(modesBody());

  it("applies a summary whose only change is holds or listener, and ignores a repeat", () => {
    const step = applyModesEvent(ready, {
      type: "summary",
      threadId: THREAD as never,
      summary: { active: 2, activeScripts: 1, holds: 3, listener: "on" },
    });
    expect(step.refetch).toBe(false);
    const next = step.state as ReadyModes;
    expect(next.roots.get(THREAD)?.summary.holds).toBe(3);
    expect(next.roots.get(THREAD)?.summary.listener).toBe("on");
    const again = applyModesEvent(next, {
      type: "summary",
      threadId: THREAD as never,
      summary: { active: 2, activeScripts: 1, holds: 3, listener: "on" },
    });
    expect(again).toEqual({ state: null, refetch: false });
  });

  it("keeps a root's identity across a snapshot that only repeats holds", () => {
    const body = (holds: number) =>
      JSON.parse(
        modesBody({
          roots: [{ ...root(THREAD, 2, 1), summary: { active: 2, activeScripts: 1, holds } }],
        }),
      ) as ModesResponse;
    const first = readyModes(body(2), null);
    expect(readyModes(body(2), first).roots.get(THREAD)).toBe(first.roots.get(THREAD));
    expect(readyModes(body(5), first).roots.get(THREAD)).not.toBe(first.roots.get(THREAD));
  });
});

describe("todo and flag mutations", () => {
  const request = (status: number, body: unknown) => {
    const seen: Array<{ method: string; url: string; body: string }> = [];
    const client = HttpClient.make((req) =>
      Effect.sync(() => {
        const text = req.body._tag === "Uint8Array" ? new TextDecoder().decode(req.body.body) : "";
        seen.push({ method: req.method, url: req.url, body: text });
        return HttpClientResponse.fromWeb(
          req,
          new Response(JSON.stringify(body), {
            status,
            headers: { "content-type": "application/json" },
          }),
        );
      }),
    );
    return { seen, client };
  };

  it.effect("posts a todo action and decodes the todo with its notify state", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, {
        version: 1,
        todo: { ...TODO, front: null, revision: 4 },
        replayed: false,
        notify: { state: "pending", error: "offline" },
      });
      const result = yield* postTodoActionAt("http://x/todos/ship-it/actions", {
        action: "unpark",
        expectedRevision: 3,
        notify: true,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(seen[0]?.method).toBe("POST");
      expect(JSON.parse(seen[0]!.body)).toEqual({
        action: "unpark",
        expectedRevision: 3,
        notify: true,
      });
      expect(result._tag === "Done" && result.value.todo.revision).toBe(4);
      expect(result._tag === "Done" && result.value.notify?.state).toBe("pending");
    }),
  );

  it.effect("reads a 409 as Stale with the current revision and sends nothing twice", () =>
    Effect.gen(function* () {
      const stale = request(409, { error: "stale", message: "Stale.", currentRevision: 9 });
      const result = yield* postTodoActionAt("http://x/a", {
        action: "retire",
        expectedRevision: 3,
      }).pipe(Effect.provideService(HttpClient.HttpClient, stale.client));
      expect(result).toEqual({ _tag: "Stale", currentRevision: 9 });
      expect(stale.seen).toHaveLength(1);
    }),
  );

  it.effect("relays a refusal as Failed", () =>
    Effect.gen(function* () {
      const bad = request(422, { error: "bad_request", message: "Not open." });
      const result = yield* postTodoActionAt("http://x/a", {
        action: "done",
        expectedRevision: 3,
      }).pipe(Effect.provideService(HttpClient.HttpClient, bad.client));
      expect(result).toEqual({ _tag: "Failed", message: "Not open." });
    }),
  );

  it.effect("reads a 422 limit_reached as Failed with the server message, not Stale", () =>
    Effect.gen(function* () {
      const message = "This list already has 200 open todos; close one first.";
      const full = request(422, { error: "limit_reached", message });
      const result = yield* postTodoActionAt("http://x/a", {
        action: "reopen",
        expectedRevision: 3,
      }).pipe(Effect.provideService(HttpClient.HttpClient, full.client));
      expect(result).toEqual({ _tag: "Failed", message });
    }),
  );

  it.effect("posts a flag dismiss with no body", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, { version: 1, dismissed: true });
      const result = yield* postFlagDismissAt("http://x/flags/quiet/e1/dismiss").pipe(
        Effect.provideService(HttpClient.HttpClient, client),
      );
      expect(seen[0]).toMatchObject({ method: "POST", url: "http://x/flags/quiet/e1/dismiss" });
      expect(result._tag === "Done" && result.value.dismissed).toBe(true);
    }),
  );

  it.effect("posts an agent cancel with no body and reads a finished agent as stale", () =>
    Effect.gen(function* () {
      const done = request(200, { version: 1, ok: true });
      const stopped = yield* postAgentCancelAt("http://x/agents/task-a/cancel").pipe(
        Effect.provideService(HttpClient.HttpClient, done.client),
      );
      expect(done.seen[0]).toMatchObject({ method: "POST", url: "http://x/agents/task-a/cancel" });
      expect(stopped._tag).toBe("Done");
      const finished = request(409, { error: "conflict", message: "That agent already finished." });
      const refused = yield* postAgentCancelAt("http://x/agents/task-a/cancel").pipe(
        Effect.provideService(HttpClient.HttpClient, finished.client),
      );
      expect(refused._tag).toBe("Stale");
    }),
  );
});

const ACTIVE_PLAN: PlanView = {
  ...emptyPlanView(),
  plan: {
    planId: "plan_alpha",
    rootThreadId: THREAD,
    title: "Phase 6 Plan",
    state: "active",
    policy: { rules: [], builtins: [] },
    policyRevision: 1,
    revision: 2,
    createdBy: THREAD,
    createdAt: "2026-12-04T10:00:00.000Z",
    updatedAt: "2026-12-04T10:05:00.000Z",
  },
};

const RESOLVED_DECISION = {
  decisionId: "D1",
  nodeId: "decide-db",
  question: "Pick storage?",
  options: [{ id: "sqlite", label: "SQLite" }],
  linkedFindingIds: [],
  deferredFindingIds: [],
  prerequisites: [],
  status: "resolved",
  answer: "SQLite",
  answerTruncated: false,
  optionId: "sqlite",
  resolvedBy: "owner",
  resolvedAt: "2026-12-04T10:10:00.000Z",
  createdBy: THREAD,
  revision: 2,
  createdAt: "2026-12-04T10:00:00.000Z",
  updatedAt: "2026-12-04T10:10:00.000Z",
};

describe("plan opt-in client and mergeOps", () => {
  it("keeps plan out of DOCK_SECTIONS and merges empty PlanView over stale state", () => {
    expect(DOCK_SECTIONS).not.toContain("plan");
    const base = decodeOps({
      version: 1,
      mode: MODE,
      summary: { active: 0, activeScripts: 0 },
      tree: [NODE],
    });
    const withPlan = mergeOps(base, decodeOpsPartial({ version: 1, plan: ACTIVE_PLAN }));
    expect(withPlan.plan?.plan?.planId).toBe("plan_alpha");
    expect(mergeOps(withPlan, { version: 1, tree: [] }).plan).toBe(withPlan.plan);
    const cleared = mergeOps(withPlan, decodeOpsPartial({ version: 1, plan: emptyPlanView() }));
    expect(cleared.plan?.plan).toBeNull();
    expect(cleared.plan?.nodes).toEqual([]);
  });

  it.effect("fetchPlanAt maps 400 from an older server directly to Unsupported", () =>
    Effect.gen(function* () {
      const older = respond(
        400,
        JSON.stringify({ error: "bad_request", message: "Unknown section: plan" }),
      );
      expect(
        yield* fetchPlanAt("http://x/ops?sections=plan").pipe(
          Effect.provideService(HttpClient.HttpClient, older),
        ),
      ).toEqual(UNSUPPORTED);
      const missingSection = respond(200, JSON.stringify({ version: 1 }));
      expect(
        yield* fetchPlanAt("http://x/ops?sections=plan").pipe(
          Effect.provideService(HttpClient.HttpClient, missingSection),
        ),
      ).toEqual(UNSUPPORTED);
      const notFound = respond(
        404,
        JSON.stringify({ error: "member_not_found", message: "Not a member." }),
      );
      expect(
        yield* fetchPlanAt("http://x/ops?sections=plan").pipe(
          Effect.provideService(HttpClient.HttpClient, notFound),
        ),
      ).toEqual({ _tag: "NotFound" });
    }),
  );

  it.effect("planStreamAt terminates on 400 Unsupported in a single request without retrying", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: () => ({
          status: 400,
          body: JSON.stringify({ error: "bad_request", message: "Unknown section: plan" }),
        }),
        streams: [sse({ type: "ready" })],
      });
      const seen: Array<PlanState> = yield* collect(
        planStreamAt({ snapshot: "http://x/ops", events: "http://x/ops/events" }, NO_RETRY),
        served.client,
      );
      expect(seen).toEqual([UNSUPPORTED]);
      expect(served.snapshots.count).toBe(1);
      expect(served.snapshotUrls).toEqual(["http://x/ops?sections=plan"]);
      expect(served.connections.count).toBe(0);
    }),
  );

  it.effect(
    "planStreamAt refreshes only on plan events and wipes stale state on empty PlanView",
    () =>
      Effect.gen(function* () {
        const served = serve({
          snapshot: (call) => ({
            status: 200,
            body: JSON.stringify({
              version: 1,
              plan: call === 0 ? ACTIVE_PLAN : emptyPlanView(),
            }),
          }),
          streams: [
            sse(
              { type: "changed", sections: ["holds", "summary"] },
              { type: "changed", sections: ["plan"] },
            ),
          ],
        });
        const seen: Array<PlanState> = yield* collect(
          planStreamAt({ snapshot: "http://x/ops", events: "http://x/ops/events" }, NO_RETRY),
          served.client,
        );
        expect(served.snapshotUrls.every((url) => url === "http://x/ops?sections=plan")).toBe(true);
        const plans = seen.flatMap((entry) =>
          entry._tag === "Ok" ? [entry.data.plan?.planId ?? null] : [],
        );
        expect(plans.slice(0, 2)).toEqual(["plan_alpha", null]);
        expect(served.snapshots.count).toBe(3);
      }),
  );

  it.effect("planStreamAt coalesces a burst of plan events into one follow-up read", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) => ({
          status: 200,
          body: JSON.stringify({
            version: 1,
            plan: call === 0 ? ACTIVE_PLAN : emptyPlanView(),
          }),
        }),
        streams: [
          sse(
            { type: "changed", sections: ["plan"] },
            { type: "changed", sections: ["plan"] },
            { type: "changed", sections: ["plan"] },
          ),
        ],
      });
      const seen: Array<PlanState> = yield* collect(
        planStreamAt({ snapshot: "http://x/ops", events: "http://x/ops/events" }, NO_RETRY),
        served.client,
      );
      const plans = seen.flatMap((entry) =>
        entry._tag === "Ok" ? [entry.data.plan?.planId ?? null] : [],
      );
      // Initial load, one coalesced follow-up read, then the reconnect load.
      expect(plans).toEqual(["plan_alpha", null, null]);
      expect(served.snapshots.count).toBe(3);
    }),
  );
});

describe("questions section", () => {
  const URLS = { snapshot: "http://x/ops", events: "http://x/ops/events" };
  const QUESTION = {
    questionId: "q1",
    askerThreadId: THREAD,
    targetThreadId: THREAD,
    depth: 2,
    blocking: true,
    escalatedAs: null,
    createdAt: "2026-12-05T10:00:00.000Z",
    preview: "Which db?",
  };
  const sectionsOf = (url: string) => new URL(url).searchParams.get("sections")?.split(",") ?? [];

  it.effect("fetchQuestionsAt maps 400 from an older server to Unsupported", () =>
    Effect.gen(function* () {
      const older = respond(400, JSON.stringify({ error: "bad_request", message: "bad sections" }));
      expect(
        yield* fetchQuestionsAt("http://x/ops?sections=questions").pipe(
          Effect.provideService(HttpClient.HttpClient, older),
        ),
      ).toEqual(UNSUPPORTED);
    }),
  );

  it.effect("loads the dock cleanly when the server rejects the questions section", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (_call, url) =>
          sectionsOf(url).includes("questions")
            ? { status: 400, body: JSON.stringify({ error: "bad_request", message: "bad" }) }
            : {
                status: 200,
                body: JSON.stringify({
                  version: 1,
                  mode: MODE,
                  summary: { active: 0, activeScripts: 0 },
                  tree: [NODE],
                }),
              },
        streams: [sse({ type: "ready" })],
      });
      const dock: Array<OpsState> = yield* collect(
        opsStreamAt(URLS, NO_RETRY, DOCK_SECTIONS),
        served.client,
      );
      expect(dock[0]?._tag).toBe("Ok");
      const questions: Array<QuestionsState> = yield* collect(
        questionsStreamAt(URLS, NO_RETRY),
        served.client,
      );
      expect(questions).toEqual([UNSUPPORTED]);
      expect(served.snapshotUrls.at(-1)).toBe("http://x/ops?sections=questions");
    }),
  );

  it.effect("questionsStreamAt refreshes only on questions events", () =>
    Effect.gen(function* () {
      const served = serve({
        snapshot: (call) => ({
          status: 200,
          body: JSON.stringify({ version: 1, questions: call === 0 ? [QUESTION] : [] }),
        }),
        streams: [
          sse(
            { type: "changed", sections: ["tree", "summary"] },
            { type: "changed", sections: ["questions"] },
          ),
        ],
      });
      const seen: Array<QuestionsState> = yield* collect(
        questionsStreamAt(URLS, NO_RETRY),
        served.client,
      );
      expect(served.snapshotUrls.every((url) => url === "http://x/ops?sections=questions")).toBe(
        true,
      );
      expect(
        seen.slice(0, 2).map((entry) => (entry._tag === "Ok" ? entry.data.length : -1)),
      ).toEqual([1, 0]);
      expect(served.snapshots.count).toBe(3);
    }),
  );
});

describe("plan owner mutations", () => {
  const request = (status: number, body: unknown) => {
    const seen: Array<{ method: string; url: string; body: string }> = [];
    const client = HttpClient.make((req) =>
      Effect.sync(() => {
        const text = req.body._tag === "Uint8Array" ? new TextDecoder().decode(req.body.body) : "";
        seen.push({ method: req.method, url: req.url, body: text });
        return HttpClientResponse.fromWeb(
          req,
          new Response(JSON.stringify(body), {
            status,
            headers: { "content-type": "application/json" },
          }),
        );
      }),
    );
    return { seen, client };
  };

  it.effect("preserves distinct 409 stale vs 409 conflict with their metadata", () =>
    Effect.gen(function* () {
      const stale = request(409, {
        error: "stale",
        message: "Plan changed.",
        currentRevision: 5,
        currentPlanId: "plan_beta",
      });
      expect(
        yield* resolvePlanDecisionAt("http://x/resolve", {
          expectedRevision: 1,
          answer: { kind: "custom", text: "Go ahead" },
          deferLinkedFindings: false,
        }).pipe(Effect.provideService(HttpClient.HttpClient, stale.client)),
      ).toEqual({
        _tag: "Stale",
        message: "Plan changed.",
        currentRevision: 5,
        currentPlanId: "plan_beta",
      });

      const conflict = request(409, {
        error: "conflict",
        message: "Downstream progressed.",
        reason: "downstream_progressed",
        affected: ["lane-a", "build-1"],
      });
      expect(
        yield* reopenPlanDecisionAt("http://x/reopen", { expectedRevision: 2 }).pipe(
          Effect.provideService(HttpClient.HttpClient, conflict.client),
        ),
      ).toEqual({
        _tag: "Conflict",
        message: "Downstream progressed.",
        reason: "downstream_progressed",
        affected: ["lane-a", "build-1"],
        prerequisites: undefined,
      });

      const prereqConflict = request(409, {
        error: "conflict",
        message: "Prerequisites incomplete.",
        reason: "prerequisites",
        prerequisites: [{ nodeId: "seam-1", status: "running" }],
      });
      expect(
        yield* resolvePlanDecisionAt("http://x/resolve", {
          expectedRevision: 1,
          answer: { kind: "option", optionId: "sqlite" },
          deferLinkedFindings: true,
        }).pipe(Effect.provideService(HttpClient.HttpClient, prereqConflict.client)),
      ).toEqual({
        _tag: "Conflict",
        message: "Prerequisites incomplete.",
        reason: "prerequisites",
        affected: undefined,
        prerequisites: [{ nodeId: "seam-1", status: "running" }],
      });
    }),
  );

  it.effect("maps 200, 400, 422, 401, 403, 404, and 500 cleanly across plan mutations", () =>
    Effect.gen(function* () {
      const okResolve = request(200, {
        version: 1,
        planRevision: 3,
        decision: RESOLVED_DECISION,
        newlyReady: ["lane-a"],
        notified: [THREAD],
      });
      const resolved = yield* resolvePlanDecisionAt("http://x/resolve", {
        expectedRevision: 1,
        answer: { kind: "option", optionId: "sqlite", note: "Fast" },
        deferLinkedFindings: false,
      }).pipe(Effect.provideService(HttpClient.HttpClient, okResolve.client));
      expect(resolved._tag).toBe("Done");

      const okArchive = request(200, {
        version: 1,
        planId: "plan_alpha",
        archivedAt: "2026-12-04T11:00:00.000Z",
      });
      const archived = yield* archivePlanAt("http://x/archive", { expectedRevision: 2 }).pipe(
        Effect.provideService(HttpClient.HttpClient, okArchive.client),
      );
      expect(archived).toEqual({
        _tag: "Done",
        value: { version: 1, planId: "plan_alpha", archivedAt: "2026-12-04T11:00:00.000Z" },
      });

      const invalid400 = request(400, { error: "bad_request", message: "Malformed body." });
      expect(
        yield* archivePlanAt("http://x/archive", { expectedRevision: 2 }).pipe(
          Effect.provideService(HttpClient.HttpClient, invalid400.client),
        ),
      ).toEqual({ _tag: "Invalid", message: "Malformed body." });

      const invalid422 = request(422, { error: "bad_request", message: "Unknown option." });
      expect(
        yield* resolvePlanDecisionAt("http://x/resolve", {
          expectedRevision: 1,
          answer: { kind: "option", optionId: "nope" },
          deferLinkedFindings: false,
        }).pipe(Effect.provideService(HttpClient.HttpClient, invalid422.client)),
      ).toEqual({ _tag: "Invalid", message: "Unknown option." });

      const forbidden = request(403, { error: "insufficient_scope", message: "Operate required." });
      expect(
        yield* archivePlanAt("http://x/archive", { expectedRevision: 2 }).pipe(
          Effect.provideService(HttpClient.HttpClient, forbidden.client),
        ),
      ).toEqual({ _tag: "Forbidden", message: "Operate required." });

      const notFound = request(404, { error: "not_found", message: "Decision missing." });
      expect(
        yield* reopenPlanDecisionAt("http://x/reopen", { expectedRevision: 2 }).pipe(
          Effect.provideService(HttpClient.HttpClient, notFound.client),
        ),
      ).toEqual({ _tag: "NotFound", message: "Decision missing." });

      const serverError = request(500, { error: "internal", message: "Oops." });
      expect(
        yield* archivePlanAt("http://x/archive", { expectedRevision: 2 }).pipe(
          Effect.provideService(HttpClient.HttpClient, serverError.client),
        ),
      ).toEqual({ _tag: "Failed", message: "Oops." });
    }),
  );

  it.effect(
    "decodes ~705-char Unicode delegated threadId verbatim through fetchPlanAt and resolvePlanDecisionAt",
    () =>
      Effect.gen(function* () {
        const planId = `plan_${"a".repeat(35)}`;
        const nodeId = "n".repeat(48);
        const attemptId = `la_${"b".repeat(37)}`;
        const longCmd = `command:mcp:${encodeURIComponent("thread:019a0000-eb4d-75a5-5784-4d1f9cb59b408")}:delegate-task:${encodeURIComponent("あ".repeat(40))}`;
        const longThreadId = `thread:delegated-task:${encodeURIComponent(longCmd)}`;
        const compactTaskId = "task:0123456789abcdef";
        expect(longThreadId.length).toBe(705);

        const planWithLongIds: PlanView = {
          ...ACTIVE_PLAN,
          plan: { ...ACTIVE_PLAN.plan!, planId, rootThreadId: longThreadId },
          nodes: [
            {
              nodeId,
              title: "Delegated Worker",
              kind: "lane",
              status: "running",
              allowEmpty: false,
              ownedFiles: ["src/a.ts"],
              produces: [],
              consumes: [],
              launchAttemptId: attemptId,
              launchCount: 1,
              threadId: longThreadId,
              taskId: compactTaskId,
              threadEnded: false,
              worktreeBound: true,
              baseCommitSha: "a".repeat(40),
              baseSource: "manual",
              verifiedHeadSha: null,
              stamp: null,
              artifactPath: null,
              notes: null,
              notesTruncated: false,
              sortKey: 1,
              revision: 1,
              createdAt: "2026-12-04T10:00:00.000Z",
              updatedAt: "2026-12-04T10:05:00.000Z",
              startedAt: "2026-12-04T10:01:00.000Z",
              finishedAt: null,
            },
          ],
        };

        const fetched = yield* fetchPlanAt("http://x/ops?sections=plan").pipe(
          Effect.provideService(
            HttpClient.HttpClient,
            respond(200, JSON.stringify({ version: 1, plan: planWithLongIds })),
          ),
        );
        expect(fetched._tag).toBe("Ok");
        if (fetched._tag !== "Ok") return;
        expect(fetched.data.plan?.rootThreadId).toBe(longThreadId);
        expect(fetched.data.nodes[0]?.threadId).toBe(longThreadId);
        expect(fetched.data.nodes[0]?.taskId).toBe(compactTaskId);

        const resolvedClient = request(200, {
          version: 1,
          planRevision: 3,
          decision: RESOLVED_DECISION,
          newlyReady: [],
          notified: [longThreadId],
        });
        const resolved = yield* resolvePlanDecisionAt("http://x/resolve", {
          expectedRevision: 1,
          answer: { kind: "option", optionId: "sqlite" },
          deferLinkedFindings: false,
        }).pipe(Effect.provideService(HttpClient.HttpClient, resolvedClient.client));
        expect(resolved._tag).toBe("Done");
        if (resolved._tag === "Done") {
          expect(resolved.value.notified).toEqual([longThreadId]);
        }
      }),
  );

  it.effect("resolvePlanDecisionsBatchAt posts batch items and decodes 200 Done response", () =>
    Effect.gen(function* () {
      const followUpDecision = {
        ...RESOLVED_DECISION,
        decisionId: "D2",
        nodeId: "decide-cache",
        question: "Pick cache layer?",
        options: [{ id: "memory", label: "In-memory" }],
        optionId: null,
        answer: "Keep it stateless",
        context: "Line 1 tradeoffs\nLine 2 constraints",
        supersedesDecisionId: "D1",
        revision: 4,
      };
      const responseBody = {
        version: 1,
        planRevision: 5,
        resolvedDecisionIds: ["D1", "D2"],
        deferredFindingIds: ["F1"],
        newlyReady: ["lane-a"],
        notified: [THREAD],
        view: {
          ...ACTIVE_PLAN,
          decisions: [RESOLVED_DECISION, followUpDecision],
        },
      };
      const { seen, client } = request(200, responseBody);
      const batchBody = {
        items: [
          {
            decisionId: "D1",
            expectedRevision: 1,
            answer: { kind: "option" as const, optionId: "sqlite", note: "Low ops overhead" },
            deferLinkedFindings: true,
          },
          {
            decisionId: "D2",
            expectedRevision: 3,
            answer: { kind: "custom" as const, text: "Keep it stateless" },
            deferLinkedFindings: false,
          },
        ],
      };
      const result = yield* resolvePlanDecisionsBatchAt(
        "http://x/threads/t/plans/plan_alpha/decisions/resolve-batch",
        batchBody,
      ).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(seen).toHaveLength(1);
      expect(seen[0]?.method).toBe("POST");
      expect(JSON.parse(seen[0]!.body)).toEqual(batchBody);
      expect(result._tag).toBe("Done");
      if (result._tag === "Done") {
        expect(result.value.planRevision).toBe(5);
        expect(result.value.resolvedDecisionIds).toEqual(["D1", "D2"]);
        expect(result.value.deferredFindingIds).toEqual(["F1"]);
        expect(result.value.newlyReady).toEqual(["lane-a"]);
        expect(result.value.notified).toEqual([THREAD]);
        expect(result.value.view.decisions[1]?.context).toBe(
          "Line 1 tradeoffs\nLine 2 constraints",
        );
        expect(result.value.view.decisions[1]?.supersedesDecisionId).toBe("D1");
      }
    }),
  );

  it.effect(
    "resolvePlanDecisionsBatchAt maps 409 Stale, 409 Conflict, 404, 400, 422, 401, 403, and 500 cleanly",
    () =>
      Effect.gen(function* () {
        const body = {
          items: [
            {
              decisionId: "D1",
              expectedRevision: 1,
              answer: { kind: "custom" as const, text: "Ship it" },
              deferLinkedFindings: false,
            },
          ],
        };

        const stale = request(409, {
          error: "stale",
          message: "Decision revision mismatch.",
          currentRevision: 4,
          currentPlanId: "plan_alpha",
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, stale.client),
          ),
        ).toEqual({
          _tag: "Stale",
          message: "Decision revision mismatch.",
          currentRevision: 4,
          currentPlanId: "plan_alpha",
        });

        const conflict = request(409, {
          error: "conflict",
          message: "D1 already resolved.",
          reason: "already_resolved",
          affected: ["lane-a"],
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, conflict.client),
          ),
        ).toEqual({
          _tag: "Conflict",
          message: "D1 already resolved.",
          reason: "already_resolved",
          affected: ["lane-a"],
          prerequisites: undefined,
        });

        const notFound = request(404, { error: "not_found", message: "Decision D1 not found." });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, notFound.client),
          ),
        ).toEqual({ _tag: "NotFound", message: "Decision D1 not found." });

        const badRequest400 = request(400, {
          error: "bad_request",
          message: "Duplicate decisionId in batch.",
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, badRequest400.client),
          ),
        ).toEqual({ _tag: "Invalid", message: "Duplicate decisionId in batch." });

        const badRequest422 = request(422, {
          error: "bad_request",
          message: "Unknown option id.",
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, badRequest422.client),
          ),
        ).toEqual({ _tag: "Invalid", message: "Unknown option id." });

        const unauthorized = request(401, {
          error: "unauthorized",
          message: "Authentication required.",
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, unauthorized.client),
          ),
        ).toEqual({ _tag: "Forbidden", message: "Authentication required." });

        const forbidden = request(403, {
          error: "insufficient_scope",
          message: "Operate scope required.",
        });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, forbidden.client),
          ),
        ).toEqual({ _tag: "Forbidden", message: "Operate scope required." });

        const failed = request(500, { error: "internal", message: "Database busy." });
        expect(
          yield* resolvePlanDecisionsBatchAt("http://x/resolve-batch", body).pipe(
            Effect.provideService(HttpClient.HttpClient, failed.client),
          ),
        ).toEqual({ _tag: "Failed", message: "Database busy." });
      }),
  );
});

describe("role guidelines", () => {
  const SECTION = {
    layer: "global",
    applies: "*",
    inherited: false,
    path: null,
    status: "ok",
    bytes: 12,
    text: "Be concise.",
    revision: 2,
  };
  const PREVIEW = {
    slug: "tester",
    checkoutRoot: "/work/repo",
    sections: [SECTION],
    rendered: "<role_guidelines>",
    bytes: 120,
    approxTokens: 30,
    budget: 12288,
  };

  const request = (status: number, body: unknown) => {
    const seen: Array<{ method: string; url: string; body: string }> = [];
    const client = HttpClient.make((req) =>
      Effect.sync(() => {
        const text = req.body._tag === "Uint8Array" ? new TextDecoder().decode(req.body.body) : "";
        seen.push({ method: req.method, url: req.url, body: text });
        return HttpClientResponse.fromWeb(
          req,
          new Response(JSON.stringify(body), {
            status,
            headers: { "content-type": "application/json" },
          }),
        );
      }),
    );
    return { seen, client };
  };

  it.effect("reads the preview of one role for a root", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, { version: 1, preview: PREVIEW });
      const url = "http://x/roles/tester/guidelines?threadId=root-1";
      const result = yield* fetchRoleGuidelinesPreviewAt(url).pipe(
        Effect.provideService(HttpClient.HttpClient, client),
      );
      expect(result).toEqual({ _tag: "Ok", data: { version: 1, preview: PREVIEW } });
      expect(seen[0]).toMatchObject({ method: "GET", url });
    }),
  );

  it.effect("reports an unknown role as NotFound and a stock server as Unsupported", () =>
    Effect.gen(function* () {
      const missing = request(404, { error: "not_found", message: "There is no role ghost." });
      expect(
        yield* fetchRoleGuidelinesPreviewAt("http://x/roles/ghost/guidelines").pipe(
          Effect.provideService(HttpClient.HttpClient, missing.client),
        ),
      ).toEqual({ _tag: "NotFound" });
      const bare = request(404, "nope");
      expect(
        (yield* fetchRoleGuidelinesPreviewAt("http://x/roles/tester/guidelines").pipe(
          Effect.provideService(HttpClient.HttpClient, bare.client),
        ))._tag,
      ).toBe("Unsupported");
    }),
  );

  it.effect("puts the global text with the revision and decodes the saved size", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, { version: 1, revision: 3, bytes: 11 });
      const result = yield* putGlobalRoleGuidelinesAt("http://x/roles/_all/guidelines", {
        text: "Be concise.",
        expectedRevision: 2,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(result).toEqual({ _tag: "Done", value: { version: 1, revision: 3, bytes: 11 } });
      expect(seen[0]?.method).toBe("PUT");
      expect(JSON.parse(seen[0]!.body)).toEqual({ text: "Be concise.", expectedRevision: 2 });
    }),
  );

  it.effect("sends empty text to delete a root row and reads back revision 0", () =>
    Effect.gen(function* () {
      const { seen, client } = request(200, { version: 1, revision: 0, bytes: 0 });
      const result = yield* putRootRoleGuidelinesAt("http://x/threads/t/roles/tester/guidelines", {
        text: "",
        expectedRevision: 4,
      }).pipe(Effect.provideService(HttpClient.HttpClient, client));
      expect(result).toEqual({ _tag: "Done", value: { version: 1, revision: 0, bytes: 0 } });
      expect(JSON.parse(seen[0]!.body)).toEqual({ text: "", expectedRevision: 4 });
    }),
  );

  it.effect("reads the current revision from a 409 and keeps a 422 message", () =>
    Effect.gen(function* () {
      const stale = request(409, { error: "stale", message: "Stale.", currentRevision: 5 });
      expect(
        yield* putGlobalRoleGuidelinesAt("http://x/roles/tester/guidelines", {
          text: "x",
          expectedRevision: 2,
        }).pipe(Effect.provideService(HttpClient.HttpClient, stale.client)),
      ).toEqual({ _tag: "Stale", currentRevision: 5 });
      const big = request(422, {
        error: "bad_request",
        message: "Guidelines are at most 4096 bytes.",
      });
      expect(
        yield* putRootRoleGuidelinesAt("http://x/threads/t/roles/tester/guidelines", {
          text: "x",
          expectedRevision: 0,
        }).pipe(Effect.provideService(HttpClient.HttpClient, big.client)),
      ).toEqual({ _tag: "Failed", message: "Guidelines are at most 4096 bytes." });
    }),
  );
});
