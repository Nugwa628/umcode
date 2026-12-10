import type { ThreadId } from "@t3tools/contracts";
import type {
  ForkOrchModesSnapshot,
  ForkOrchSnapshot,
  ForkOrchStreamItem,
  ForkOrchSubscribeInput,
} from "@t3tools/contracts/fork/orchestrationStream";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { resetOpsStores } from "./opsStore";
import { ForkStreamNotBound, provideForkOrchTransport } from "./opsTransport";
import type { OpsSection, OpsSections } from "./wire";

type FakeQueue = Queue.Queue<
  readonly [ForkOrchSubscribeInput, ForkOrchStreamItem],
  ForkStreamNotBound | Cause.Done
>;

/** Test support: a fork stream a browser test drives by hand, in place of the mocked HTTP and SSE reads. */
export const installFakeForkStream = (
  onSubscribe?: (input: ForkOrchSubscribeInput, emit: (item: ForkOrchStreamItem) => void) => void,
) => {
  type LiveEntry = {
    readonly input: ForkOrchSubscribeInput;
    readonly queue: FakeQueue;
  };
  const live = new Set<LiveEntry>();
  const inputs: Array<ForkOrchSubscribeInput> = [];
  const emit = (item: ForkOrchStreamItem) => {
    for (const entry of live) Queue.offerUnsafe(entry.queue, [entry.input, item]);
  };
  const handle = {
    emit,
    inputs,
    /** While true, each new subscription fails as a server without the fork stream does. */
    unsupported: false,
    [Symbol.dispose]: () => {
      restore();
      resetOpsStores({ restart: false });
    },
  };
  const restore = provideForkOrchTransport((_environmentId, options) =>
    Stream.callback<readonly [ForkOrchSubscribeInput, ForkOrchStreamItem], ForkStreamNotBound>(
      (queue) =>
        Effect.gen(function* () {
          let current: LiveEntry | null = null;
          const open = () => {
            if (current !== null) live.delete(current);
            const input = options.buildInput();
            inputs.push(input);
            if (handle.unsupported) {
              Queue.failCauseUnsafe(queue, Cause.fail(new ForkStreamNotBound()));
              return;
            }
            const entry: LiveEntry = { input, queue };
            current = entry;
            live.add(entry);
            onSubscribe?.(input, (item) => Queue.offerUnsafe(queue, [input, item]));
          };
          open();
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              if (current !== null) live.delete(current);
            }),
          );
          yield* Stream.runForEach(options.resubscribe, () => Effect.sync(open)).pipe(
            Effect.forkScoped({ startImmediately: true }),
          );
        }),
    ),
  );
  resetOpsStores();
  return handle;
};

const SECTION_FIELDS: Record<OpsSection, ReadonlyArray<keyof OpsSections>> = {
  mode: ["mode", "promotion"],
  summary: ["summary"],
  tree: ["tree"],
  roles: ["roles"],
  burn: ["burn"],
  todos: ["todos", "undelivered"],
  holds: ["holds"],
  flags: ["flags"],
  achat: ["achat"],
  plan: ["plan"],
  questions: ["questions"],
};

/**
 * The sections a subscription asked for, picked from a full ops body. Fixtures are the JSON the old
 * `GET ops` stub served, so the body is taken as it comes, like a decoded response would have been.
 */
const pickSections = (body: object, interests: Iterable<OpsSection>): OpsSections => {
  const fields: Partial<Record<keyof OpsSections, unknown>> = body;
  const picked: Partial<Record<keyof OpsSections, unknown>> = {};
  for (const section of interests) {
    for (const field of SECTION_FIELDS[section]) {
      if (fields[field] !== undefined) picked[field] = fields[field];
    }
  }
  return picked as OpsSections;
};

const snapshotOf = (rootThreadId: string, sections: OpsSections, rev = 1): ForkOrchSnapshot => ({
  _tag: "snapshot",
  rootThreadId: rootThreadId as ThreadId,
  rev,
  sections,
});

/** A modes body as `GET /modes` served it; `version` is dropped. */
export type FakeModesBody = Omit<ForkOrchModesSnapshot, "_tag" | "rev" | "cooldowns"> & {
  readonly version?: number;
  readonly cooldowns?: ForkOrchModesSnapshot["cooldowns"];
};

const modesSnapshotOf = (body: FakeModesBody, rev = 1): ForkOrchModesSnapshot => {
  const { version: _version, ...rest } = body;
  return { _tag: "modesSnapshot", rev, ...rest, cooldowns: rest.cooldowns ?? [] };
};

export interface FakeOpsServer {
  /** The root a viewer belongs to, or null when it is in no orchestration. Default: the viewer is its own root. */
  readonly rootOf?: (threadId: ThreadId) => ThreadId | null;
  /** Every section the root has right now; a snapshot carries only the ones subscribed. Read again on each snapshot. */
  readonly sections?: (rootThreadId: ThreadId) => object;
  /** The modes body right now, read again on each modes snapshot; without it a modes subscription gets nothing. */
  readonly modes?: () => FakeModesBody;
  /** Called for each root snapshot sent, for tests that count reads. */
  readonly onSnapshot?: (rootThreadId: ThreadId, interests: ReadonlySet<OpsSection>) => void;
  /** A pending promise holds each answer (and `refresh`) until it settles, like a slow `GET ops`. */
  readonly gate?: () => Promise<unknown> | undefined;
}

/**
 * A fake fork stream that answers each subscription like the server: `bound` per viewer, one
 * snapshot per root (skipped when the store resumes at the current rev) and a modes snapshot
 * (always, which an unchanged store ignores).
 * `refresh` and `refreshModes` stand in for the old "SSE change, then refetch".
 */
export const serveFakeOps = (server: FakeOpsServer) => {
  // Only a rev this server sent can be resumed; a store kept from an earlier test holds another's.
  const revs = new Map<ThreadId, number>();
  const interests = new Map<ThreadId, ReadonlySet<OpsSection>>();
  let modesRev = 1;
  const rootOf = server.rootOf ?? ((threadId: ThreadId) => threadId);
  const snapshot = (rootThreadId: ThreadId, wanted: ReadonlySet<OpsSection>) => {
    const sections = pickSections(server.sections?.(rootThreadId) ?? {}, wanted);
    server.onSnapshot?.(rootThreadId, wanted);
    return snapshotOf(rootThreadId, sections, revs.get(rootThreadId) ?? 1);
  };
  const gated = (run: () => void) => {
    const pending = server.gate?.();
    if (pending === undefined) run();
    else void pending.then(run);
  };
  const answer = (input: ForkOrchSubscribeInput, emit: (item: ForkOrchStreamItem) => void) => {
    const roots = new Map<ThreadId, { wanted: Set<OpsSection>; resumable: boolean }>();
    for (const viewer of input.roots) {
      const rootThreadId = rootOf(viewer.threadId);
      emit({ _tag: "bound", threadId: viewer.threadId, rootThreadId });
      if (rootThreadId === null) continue;
      const entry = roots.get(rootThreadId) ?? { wanted: new Set<OpsSection>(), resumable: true };
      for (const section of viewer.interests) entry.wanted.add(section);
      entry.resumable &&= revs.has(rootThreadId) && viewer.afterRev === revs.get(rootThreadId);
      roots.set(rootThreadId, entry);
    }
    for (const [rootThreadId, { wanted, resumable }] of roots) {
      interests.set(rootThreadId, wanted);
      if (!revs.has(rootThreadId)) revs.set(rootThreadId, 1);
      if (!resumable) emit(snapshot(rootThreadId, wanted));
    }
    // Always answered: a store only resumes after its stream ends if that subscription delivered something.
    if (input.modes && server.modes !== undefined) emit(modesSnapshotOf(server.modes(), modesRev));
  };
  const stream = installFakeForkStream((input, emit) => gated(() => answer(input, emit)));
  return Object.assign(stream, {
    /** Sends every subscribed root (or just `rootThreadId`) a fresh snapshot at the next rev, after `gate`. */
    refresh: (rootThreadId?: string) =>
      gated(() => {
        for (const [root, wanted] of interests) {
          if (rootThreadId !== undefined && root !== rootThreadId) continue;
          revs.set(root, (revs.get(root) ?? 1) + 1);
          stream.emit(snapshot(root, wanted));
        }
      }),
    /** Sends a fresh modes snapshot at the next rev. */
    refreshModes: () => {
      if (server.modes === undefined) return;
      modesRev += 1;
      stream.emit(modesSnapshotOf(server.modes(), modesRev));
    },
  });
};
