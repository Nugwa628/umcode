import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";

import { fetchFrontsAt, frontsStreamFrom, postFrontAt } from "./client";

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

const listBody = JSON.stringify({
  version: 1,
  threadId: "thread-1",
  revision: 3,
  items: [],
  undelivered: [],
});

const fetchWith = (client: HttpClient.HttpClient) =>
  fetchFrontsAt("http://x/api/fork/fronts").pipe(
    Effect.provideService(HttpClient.HttpClient, client),
  );

describe("fetchFrontsAt", () => {
  it.effect("accepts a v1 JSON list", () =>
    Effect.gen(function* () {
      expect(yield* fetchWith(respond(200, listBody))).toMatchObject({ _tag: "Ok" });
    }),
  );

  it.effect("treats HTML with 200, a bare 404 and an undecodable body as unsupported", () =>
    Effect.gen(function* () {
      const unsupported = { _tag: "Unsupported" };
      expect(yield* fetchWith(respond(200, "<html></html>", "text/html"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(404, "not found", "text/plain"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(404, "{}"))).toEqual(unsupported);
      expect(yield* fetchWith(respond(200, '{"version":2}'))).toEqual(unsupported);
    }),
  );

  it.effect("reports the fork's own 404 as a failure", () =>
    Effect.gen(function* () {
      const body = JSON.stringify({
        error: "thread_not_found",
        message: "That thread does not exist.",
      });
      expect(yield* fetchWith(respond(404, body))).toEqual({
        _tag: "Failed",
        message: "That thread does not exist.",
      });
    }),
  );
});

interface Server {
  readonly lists: Array<number>;
  readonly client: HttpClient.HttpClient;
}

// Each list read answers the next status; a 200 carries the next revision.
const serve = (options: {
  readonly listStatuses?: ReadonlyArray<number>;
  readonly listRevisions?: ReadonlyArray<number>;
}): Server => {
  const lists: Array<number> = [];
  const client = HttpClient.make((request) => {
    const status = options.listStatuses?.[lists.length] ?? 200;
    lists.push(status);
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(
          status === 200
            ? JSON.stringify({
                version: 1,
                threadId: "thread-1",
                revision: options.listRevisions?.[lists.length - 1] ?? 3,
                items: [],
                undelivered: [],
              })
            : "down",
          {
            status,
            headers: { "content-type": status === 200 ? "application/json" : "text/plain" },
          },
        ),
      ),
    );
  });
  return { lists, client };
};

const collectStream = (server: Server, revisions: ReadonlyArray<number>) =>
  frontsStreamFrom(Stream.fromIterable(revisions), "http://x/api/fork/fronts", {
    list: Schedule.recurs(5),
    reconnect: Schedule.recurs(5),
  }).pipe(
    Stream.runCollect,
    Effect.provideService(HttpClient.HttpClient, server.client),
    Effect.map((lists) => [...lists].map((data) => data.revision)),
  );

describe("frontsStreamFrom", () => {
  it.effect("reads once on subscribe and once per announced revision above the one read", () =>
    Effect.gen(function* () {
      const server = serve({ listRevisions: [3, 4, 5] });
      expect(yield* collectStream(server, [3, 4, 4, 2, 5])).toEqual([3, 4, 5]);
      expect(server.lists).toEqual([200, 200, 200]);
    }),
  );

  it.effect("does not read again for a revision the first read already covered", () =>
    Effect.gen(function* () {
      const server = serve({});
      expect(yield* collectStream(server, [3, 3])).toEqual([3]);
      expect(server.lists).toEqual([200]);
    }),
  );

  it.effect("retries a transient list failure instead of waiting for another write", () =>
    Effect.gen(function* () {
      const server = serve({ listStatuses: [503, 503, 200] });
      expect(yield* collectStream(server, [])).toEqual([3]);
      expect(server.lists).toEqual([503, 503, 200]);
    }),
  );

  it.effect("starts over after the retries run out and reads again", () =>
    Effect.gen(function* () {
      const server = serve({ listStatuses: [500, 500, 500, 500, 200] });
      expect(yield* collectStream(server, [])).toEqual([3]);
      expect(server.lists).toEqual([500, 500, 500, 500, 200]);
    }),
  );
});

describe("postFrontAt", () => {
  const post = (client: HttpClient.HttpClient) =>
    postFrontAt("http://x/api/fork/fronts/retire", {
      threadId: "t" as never,
      id: "a",
      revision: 1,
    }).pipe(Effect.provideService(HttpClient.HttpClient, client));

  it.effect("maps 200, 409 and other answers", () =>
    Effect.gen(function* () {
      const done = JSON.stringify({
        version: 1,
        threadId: "t",
        id: "a",
        revision: 2,
        threadRevision: 3,
        replayed: false,
      });
      expect(yield* post(respond(200, done))).toMatchObject({ _tag: "Done" });
      expect(
        yield* post(respond(409, '{"error":"stale","message":"m","currentRevision":5}')),
      ).toEqual({ _tag: "Stale" });
      expect(yield* post(respond(500, "oops", "text/plain"))).toEqual({
        _tag: "Failed",
        message: "The server answered 500.",
      });
    }),
  );

  it.effect("reports a transport failure", () =>
    Effect.gen(function* () {
      const client = HttpClient.make((request) =>
        Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request }),
          }),
        ),
      );
      expect(yield* post(client)).toMatchObject({ _tag: "Failed" });
    }),
  );
});
