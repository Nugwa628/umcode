/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { parseThreadKey } from "@t3tools/client-runtime/state/entities";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import { opsStoreFor } from "../orchestration/opsStore";
import { frontsStreamFrom, postFrontAt, type FrontsMutation } from "./client";
import type { FrontsRetireRequest, FrontsUnparkRequest } from "./wire";

const FRONTS_PATH = "/api/fork/fronts";

const frontsRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

/** The thread's open fronts: one read on mount, then one per revision the environment's shared stream announces. */
export const frontsAtomFamily = Atom.family((key: string) => {
  const { environmentId, threadId } = parseThreadKey(key);
  // The primary environment may be off; then there is nothing to show.
  const stream = Effect.try({
    try: () => resolvePrimaryEnvironmentHttpUrl(FRONTS_PATH, { threadId }),
    catch: () => "primary environment off" as const,
  }).pipe(
    Effect.map((list) =>
      frontsStreamFrom(opsStoreFor(environmentId).frontsRevisions(threadId), list),
    ),
    Effect.orElseSucceed(() => Stream.empty),
    Stream.unwrap,
  );
  return frontsRuntime.atom(stream).pipe(Atom.withLabel(`fork-fronts:${key}`));
});

const post = (path: "retire" | "unpark", body: FrontsRetireRequest | FrontsUnparkRequest) =>
  Effect.try({
    try: () => resolvePrimaryEnvironmentHttpUrl(`${FRONTS_PATH}/${path}`),
    catch: () => "primary environment off" as const,
  }).pipe(
    Effect.flatMap((url) => postFrontAt(url, body)),
    Effect.orElseSucceed((): FrontsMutation => ({
      _tag: "Failed",
      message: "The primary environment is off.",
    })),
  );

export const retireFrontAtom = frontsRuntime.fn<FrontsRetireRequest>()((body) =>
  post("retire", body),
);
export const unparkFrontAtom = frontsRuntime.fn<FrontsUnparkRequest>()((body) =>
  post("unpark", body),
);
