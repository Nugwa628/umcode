import { ThreadId, type RuntimeMode } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import * as Bus from "../bus.ts";
import { OrchStore } from "../store.ts";
import type { RoleRoute, RootRoles } from "../wire.ts";
import { cacheRootRoles, keepRoots, setProviders } from "./cache.ts";
import { cooldownView } from "./cooldowns.ts";
import { resolveRoleTarget } from "./resolve.ts";
import { guidelineSummaries } from "./guidelines.ts";
import { loadRoles, rootRoleViews, withGuidelines } from "./store.ts";

const COALESCE = Duration.seconds(1);

export interface RootLaunch {
  readonly projectId: string | null;
  readonly cwd: string | null;
  readonly runtimeMode: RuntimeMode;
}

/** The root thread's project, folder and mode: the launch a displayed route previews. */
export const rootLaunchOf = Effect.fn("OrchRoles.rootLaunch")(function* (rootThreadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null || shell === undefined) {
    return { projectId: null, cwd: null, runtimeMode: "full-access" } satisfies RootLaunch;
  }
  const project = yield* projects.getById(shell.projectId).pipe(
    Effect.map(Option.getOrUndefined),
    Effect.orElseSucceed(() => undefined),
  );
  return {
    projectId: shell.projectId,
    cwd: shell.worktreePath ?? project?.workspaceRoot ?? null,
    runtimeMode: shell.runtimeMode,
  } satisfies RootLaunch;
});

/** Roles, displayed routes and cooldowns for one root; a preview reads snapshots and never refreshes a provider. */
export const computeRootRoles = Effect.fn("OrchRoles.rootRoles")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const launch = yield* rootLaunchOf(rootThreadId);
  const summaries = yield* guidelineSummaries({
    root: rootThreadId,
    cwd: launch.cwd,
    roles: (yield* loadRoles()).map((row) => ({ slug: row.slug, base: row.inheritsFrom })),
  });
  const roles = withGuidelines(yield* rootRoleViews(rootThreadId), summaries);
  const routes: Record<string, RoleRoute> = {};
  for (const role of roles) {
    routes[role.slug] = yield* resolveRoleTarget(rootThreadId, role.slug, {
      projectId: launch.projectId,
      cwd: launch.cwd,
      callerRuntimeMode: launch.runtimeMode,
      refresh: false,
    });
  }
  const now = DateTime.formatIso(yield* DateTime.now);
  const cooldowns = (yield* store.listCooldowns(now)).map(cooldownView);
  return { roles, routes, cooldowns, shared: summaries.shared } satisfies RootRoles;
});

const earliestUntil = (roles: RootRoles, now: number): number | undefined => {
  const times = [
    ...roles.cooldowns.map((cooldown) => cooldown.until),
    ...Object.values(roles.routes).flatMap((route) =>
      route.skipped.flatMap((skip) => (skip.until === undefined ? [] : [skip.until])),
    ),
  ]
    .map((until) => Date.parse(until))
    .filter((at) => Number.isFinite(at) && at > now);
  return times.length === 0 ? undefined : Math.min(...times);
};

/** `only` limits the pass to those roots; `expiries` keeps each computed root's next route expiry so a partial pass never forgets the others. */
const recompute = Effect.fn("OrchRoles.recompute")(function* (
  only: ReadonlySet<string> | undefined,
  expiries: Map<string, number>,
) {
  const store = yield* OrchStore;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  setProviders(yield* registry.getProviders);
  yield* loadRoles();
  const now = yield* DateTime.now;
  yield* store.pruneCooldowns(DateTime.formatIso(now));
  const enabled = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  const enabledIds = new Set(enabled.map((mode) => mode.threadId));
  keepRoots(enabledIds);
  for (const root of expiries.keys()) if (!enabledIds.has(root)) expiries.delete(root);
  for (const mode of enabled) {
    if (only !== undefined && !only.has(mode.threadId)) continue;
    const roles = yield* computeRootRoles(mode.threadId);
    if (cacheRootRoles(mode.threadId, roles)) {
      Bus.publish({ type: "ops", rootThreadId: mode.threadId, sections: ["roles"] });
    }
    const at = earliestUntil(roles, now.epochMilliseconds);
    if (at === undefined) expiries.delete(mode.threadId);
    else expiries.set(mode.threadId, at);
  }
  return expiries.size === 0 ? undefined : Math.min(...expiries.values()) - now.epochMilliseconds;
});

/** Keeps displayed routes true: role and cooldown changes, provider and settings changes, and the next expiry, coalesced at one second. */
export const liveRolesLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const registry = yield* ProviderRegistry.ProviderRegistry;
    const settings = yield* ServerSettingsService.ServerSettingsService;
    const dirty = yield* Queue.sliding<true>(1);
    const pending = { all: false, roots: new Set<string>() };
    const expiries = new Map<string, number>();
    const markSync = (root?: string) => {
      if (root === undefined) pending.all = true;
      else pending.roots.add(root);
      Queue.offerUnsafe(dirty, true);
    };
    const mark = (root?: string) => Effect.sync(() => markSync(root));
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bus.addListener((event) => {
          if (event.type === "roles") markSync(event.rootThreadId);
          else if (event.type === "mode") markSync();
        }),
      ),
      (unsubscribe) => Effect.sync(unsubscribe),
    );
    yield* Effect.forkScoped(Stream.runForEach(registry.streamChanges, () => mark()));
    yield* Effect.forkScoped(Stream.runForEach(settings.streamChanges, () => mark()));
    yield* Effect.forkScoped(
      Effect.gen(function* () {
        let timer: Effect.Effect<boolean> = Effect.never;
        for (;;) {
          const expired = yield* Effect.raceFirst(Queue.take(dirty).pipe(Effect.as(false)), timer);
          if (expired) pending.all = true;
          yield* Effect.sleep(COALESCE);
          yield* Queue.poll(dirty);
          const only = pending.all ? undefined : new Set(pending.roots);
          pending.all = false;
          pending.roots.clear();
          const wait = yield* recompute(only, expiries).pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause as Cause.Cause<never>)
                : Effect.logWarning("Could not recompute orchestration routes.", {
                    cause: Cause.pretty(cause),
                  }).pipe(Effect.as(undefined)),
            ),
          );
          timer =
            wait === undefined
              ? Effect.never
              : Effect.sleep(Duration.millis(wait + 1)).pipe(Effect.as(true));
        }
      }),
    );
    yield* mark();
  }),
);
