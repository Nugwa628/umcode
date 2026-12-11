/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientError, HttpClientRequest } from "effect/http";

import {
  FrontsErrorResponse,
  FrontsListResponse,
  FrontsMutationResponse,
  type FrontsRetireRequest,
  type FrontsUnparkRequest,
} from "./wire";

export type FrontsFetch =
  | { readonly _tag: "Ok"; readonly data: FrontsListResponse }
  | { readonly _tag: "Unsupported" }
  | { readonly _tag: "Failed"; readonly message: string; readonly retryable?: true };

export type FrontsMutation =
  | { readonly _tag: "Done"; readonly response: FrontsMutationResponse }
  | { readonly _tag: "Stale" }
  | { readonly _tag: "Failed"; readonly message: string };

const UNSUPPORTED: FrontsFetch = { _tag: "Unsupported" };

const decodeList = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsListResponse));
const decodeError = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsErrorResponse));
const decodeMutation = Schema.decodeUnknownEffect(Schema.fromJsonString(FrontsMutationResponse));

const isJson = (contentType: string | undefined) => /^application\/json/i.test(contentType ?? "");

/** One read of the list. A server without the fork routes is Unsupported, never an error. */
export const fetchFrontsAt = Effect.fn("fronts.fetch")(function* (
  url: string,
): Effect.fn.Return<FrontsFetch, HttpClientError.HttpClientError, HttpClient.HttpClient> {
  const client = yield* HttpClient.HttpClient;
  const response = yield* client.get(url);
  // A proxy's 5xx page is a transient outage, not a stock server.
  if (response.status >= 500) return failed(response.status);
  // Unknown paths can fall through to the static route and answer HTML with 200.
  if (!isJson(response.headers["content-type"])) return UNSUPPORTED;
  const text = yield* response.text;
  if (response.status === 200) {
    return yield* decodeList(text).pipe(
      Effect.map((data): FrontsFetch => ({ _tag: "Ok", data })),
      Effect.orElseSucceed(() => UNSUPPORTED),
    );
  }
  const error = yield* decodeError(text).pipe(Effect.option);
  // Only the fork's own error body proves the routes exist; any other 404 is a stock server.
  if (Option.isNone(error)) return response.status === 404 ? UNSUPPORTED : failed(response.status);
  return {
    _tag: "Failed",
    message: error.value.message,
    ...(response.status >= 500 ? { retryable: true as const } : {}),
  };
});

const failed = (status: number): FrontsFetch => ({
  _tag: "Failed",
  message: `The server answered ${status}.`,
  ...(status >= 500 ? { retryable: true as const } : {}),
});

const RECONNECT = Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("30 seconds")]);

// A list read that fails with a 5xx or a network error is retried a few times before the stream reconnects.
const LIST_RETRY = Schedule.exponential("500 millis");
const LIST_RETRIES = 3;

class Disconnected extends Schema.TaggedError<Disconnected>()("FrontsDisconnected", {}) {}

class ListUnavailable extends Schema.TaggedError<ListUnavailable>()("FrontsListUnavailable", {}) {}

const fetchWithRetry = (url: string, schedule: Schedule.Schedule<unknown, unknown>) =>
  fetchFrontsAt(url).pipe(
    Effect.filterOrFail(
      (result) => !(result._tag === "Failed" && result.retryable === true),
      () => new ListUnavailable(),
    ),
    Effect.mapError(() => new ListUnavailable()),
    Effect.retry({ schedule, times: LIST_RETRIES }),
    // Out of retries: fail the stream so it reconnects and reads the current revision again.
    Effect.mapError(() => new Disconnected()),
  );

/** The list read once on subscribe, then once per announced revision above the one already read, so a write is read after its commit. */
export const frontsStreamFrom = (
  revisions: Stream.Stream<number>,
  listUrl: string,
  timing: {
    readonly list: Schedule.Schedule<unknown, unknown>;
    readonly reconnect: Schedule.Schedule<unknown, unknown>;
  } = { list: LIST_RETRY, reconnect: RECONNECT },
): Stream.Stream<FrontsListResponse, never, HttpClient.HttpClient> =>
  Stream.unwrap(
    Effect.sync(() => {
      // Outlives reconnects, so a retry that announces the revision already read fetches nothing.
      let fetched: number | null = null;
      return Stream.concat(Stream.make(null), revisions).pipe(
        // Decided per element at read time: a chunk of hints must not all compare against a stale `fetched`.
        Stream.mapEffect((revision) =>
          (revision === null ? fetched === null : fetched === null || revision > fetched)
            ? fetchWithRetry(listUrl, timing.list)
            : Effect.succeed(null),
        ),
        Stream.filterMap((result) => {
          if (result === null || result._tag !== "Ok") return Result.failVoid;
          fetched = result.data.revision;
          return Result.succeed(result.data);
        }),
        Stream.retry(timing.reconnect),
        Stream.orDie,
      );
    }),
  );

export const postFrontAt = Effect.fn("fronts.post")(
  function* (url: string, body: FrontsRetireRequest | FrontsUnparkRequest) {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(body)),
    );
    const text = yield* response.text;
    if (response.status === 200) {
      return yield* decodeMutation(text).pipe(
        Effect.map((decoded): FrontsMutation => ({ _tag: "Done", response: decoded })),
      );
    }
    if (response.status === 409) return { _tag: "Stale" } satisfies FrontsMutation;
    const error = yield* decodeError(text).pipe(Effect.option);
    return {
      _tag: "Failed",
      message: Option.isSome(error)
        ? error.value.message
        : `The server answered ${response.status}.`,
    } satisfies FrontsMutation;
  },
  Effect.catch((error) =>
    Effect.succeed<FrontsMutation>({ _tag: "Failed", message: error.message }),
  ),
);
