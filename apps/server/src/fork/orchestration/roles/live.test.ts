// @effect-diagnostics globalDate:off
import { expect, it } from "@effect/vitest";
import type { ServerProvider, ServerSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSettingsService from "../../../serverSettings.ts";
import * as Bus from "../bus.ts";
import { applyMode } from "../membership.ts";
import { resetForTests } from "../membershipCache.ts";
import { layerMemory, OrchStore } from "../store.ts";
import { FakeRouting, FakeWorld, fakeProvider } from "../testkit.ts";
import { cachedRootRoles, resetLiveRolesForTests } from "./cache.ts";
import { liveRolesLayer } from "./live.ts";
import { resetRolesSnapshotForTests, saveRole } from "./store.ts";

const ROOT = "thread-root";
const iso = (ms: number) => new Date(ms).toISOString();

it.effect(
  "keeps a root's displayed route true across a cooldown expiry, a registry change and a settings change",
  () =>
    Effect.gen(function* () {
      resetForTests();
      resetLiveRolesForTests();
      resetRolesSnapshotForTests();
      const providerChanges = yield* Queue.unbounded<ReadonlyArray<ServerProvider>>();
      const settingsChanges = yield* Queue.unbounded<ServerSettings>();
      const claude = fakeProvider({ instanceId: "claudeAgent", models: ["claude-opus"] });
      const codex = fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] });
      const routing = new FakeRouting([claude, codex]);
      const world = new FakeWorld();
      world.add(ROOT);
      const deps = yield* Layer.build(
        Layer.mergeAll(
          layerMemory,
          world.layer,
          routing.layer(
            {},
            {
              providers: Stream.fromQueue(providerChanges),
              settings: Stream.fromQueue(settingsChanges),
            },
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        applyMode(yield* store.putMode(ROOT, { enabled: true, source: "owner" }, null));
        yield* saveRole("reviewer", {
          chain: [
            { providerInstanceId: "claudeAgent", model: "claude-opus" },
            { providerInstanceId: "codex", model: "gpt-5" },
          ],
          expectedRevision: 1,
        });
        yield* store.putCooldown({
          providerInstanceId: "claudeAgent",
          model: "claude-opus",
          reason: "rate_limit",
          sourceThreadId: null,
          detail: null,
          startedAt: iso(0),
          untilAt: iso(10 * 60_000),
        });
        const published = yield* Queue.unbounded<true>();
        const feed = yield* Bus.subscribe;
        yield* Effect.forkScoped(
          Stream.runForEach(
            feed.pipe(
              Stream.filter(
                (event) =>
                  event.type === "ops" &&
                  event.rootThreadId === ROOT &&
                  event.sections.includes("roles"),
              ),
            ),
            () => Queue.offer(published, true),
          ),
        );
        yield* Layer.build(liveRolesLayer);
        const reviewer = () => cachedRootRoles(ROOT)?.routes.reviewer;

        yield* TestClock.adjust("1 second");
        yield* Queue.take(published);
        expect(reviewer()).toMatchObject({
          target: { model: "gpt-5" },
          skipped: [{ reason: "cooldown", until: iso(10 * 60_000) }],
        });

        yield* TestClock.adjust("10 minutes");
        yield* TestClock.adjust("1 second");
        yield* Queue.take(published);
        expect(reviewer()).toMatchObject({ entryIndex: 0, target: { model: "claude-opus" } });
        expect(yield* store.listCooldowns(iso(0))).toEqual([]);

        routing.providers = [codex];
        yield* Queue.offer(providerChanges, routing.providers);
        yield* TestClock.adjust("1 second");
        yield* Queue.take(published);
        expect(reviewer()).toMatchObject({
          target: { model: "gpt-5" },
          skipped: [{ reason: "instance_missing" }],
        });

        routing.providers = [claude, codex];
        const settings = yield* ServerSettingsService.ServerSettingsService;
        const next = yield* settings.updateSettings({
          providerInstances: { claudeAgent: { driver: "claudeAgent", enabled: false } },
        } as never);
        yield* Queue.offer(settingsChanges, next);
        yield* TestClock.adjust("1 second");
        yield* Queue.take(published);
        expect(reviewer()).toMatchObject({
          target: { model: "gpt-5" },
          skipped: [{ entry: { providerInstanceId: "claudeAgent" }, reason: "project_disabled" }],
        });
      }).pipe(Effect.provideContext(deps));
    }).pipe(Effect.scoped),
);

it.effect("recomputes only the root a root-scoped roles event names", () =>
  Effect.gen(function* () {
    resetForTests();
    resetLiveRolesForTests();
    resetRolesSnapshotForTests();
    const other = "thread-other";
    const claude = fakeProvider({ instanceId: "claudeAgent", models: ["claude-opus"] });
    const codex = fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] });
    const routing = new FakeRouting([claude, codex]);
    const world = new FakeWorld();
    world.add(ROOT);
    world.add(other);
    const shellReads = new Map<string, number>();
    const shellOf = world.shellOf.bind(world);
    world.shellOf = (id) => {
      shellReads.set(id, (shellReads.get(id) ?? 0) + 1);
      return shellOf(id);
    };
    const deps = yield* Layer.build(Layer.mergeAll(layerMemory, world.layer, routing.layer()));
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      applyMode(yield* store.putMode(ROOT, { enabled: true, source: "owner" }, null));
      applyMode(yield* store.putMode(other, { enabled: true, source: "owner" }, null));
      yield* saveRole("reviewer", {
        chain: [
          { providerInstanceId: "claudeAgent", model: "claude-opus" },
          { providerInstanceId: "codex", model: "gpt-5" },
        ],
        expectedRevision: 1,
      });
      const published = yield* Queue.unbounded<string>();
      const feed = yield* Bus.subscribe;
      yield* Effect.forkScoped(
        Stream.runForEach(
          feed.pipe(
            Stream.filter((event) => event.type === "ops" && event.sections.includes("roles")),
          ),
          (event) =>
            event.type === "ops" ? Queue.offer(published, event.rootThreadId) : Effect.void,
        ),
      );
      yield* Layer.build(liveRolesLayer);
      yield* TestClock.adjust("1 second");
      expect(new Set([yield* Queue.take(published), yield* Queue.take(published)])).toEqual(
        new Set([ROOT, other]),
      );
      shellReads.clear();

      yield* store.putCooldown({
        providerInstanceId: "claudeAgent",
        model: "claude-opus",
        reason: "rate_limit",
        sourceThreadId: null,
        detail: null,
        startedAt: iso(0),
        untilAt: iso(10 * 60_000),
      });
      Bus.publish({ type: "roles", rootThreadId: ROOT });
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.take(published)).toBe(ROOT);
      expect(shellReads.get(ROOT)).toBeGreaterThan(0);
      expect(shellReads.get(other)).toBeUndefined();
      expect(cachedRootRoles(other)?.routes.reviewer?.skipped).toEqual([]);

      Bus.publish({ type: "roles" });
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.take(published)).toBe(other);
      expect(cachedRootRoles(other)?.routes.reviewer?.skipped).toMatchObject([
        { reason: "cooldown" },
      ]);
    }).pipe(Effect.provideContext(deps));
  }).pipe(Effect.scoped),
);
