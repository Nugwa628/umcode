import { useAtomValue } from "@effect/atom-react";
import { createMemoryHistory } from "@tanstack/react-router";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import { compileResolvedKeybindingsConfig, DEFAULT_KEYBINDINGS } from "@t3tools/shared/keybindings";
import type * as Context from "effect/Context";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { AppRoot } from "~/AppRoot";
import "~/components/ChatView";
import { __setClientSettingsForTests } from "~/hooks/useSettings";
import { getRouter } from "~/router";
import { AppAtomRegistryProvider, appAtomRegistry } from "~/rpc/atomRegistry";
import { primaryServerKeybindingsAtom } from "~/state/server";
import {
  ENVIRONMENT_ID,
  emitThreadEvent,
  installFakeEnvironment,
  threadWithHistory,
  type FakeDriver,
} from "../../../test/fakeEnvironment";
import { act, render } from "../../../test/render";
import { useThreadLifecycle } from "~/components/chat/useThreadLifecycle";
import * as Stream from "effect/Stream";

import type { ModesState } from "./client";
import { resetOpsStores } from "./opsStore";
import {
  ForkStreamNotBound,
  provideForkOrchTransport,
  type ForkOrchTransport,
} from "./opsTransport";
import { useOrchestrationRootState, type OrchestrationRootState } from "./clientAtoms";

const control = vi.hoisted(() => ({
  modes: null as unknown,
  primary: undefined as { readonly id: string | null } | undefined,
  bareChat: false,
  interrupts: [] as Array<{ readonly environmentId: string; readonly input: unknown }>,
}));

vi.mock("../../../../../packages/client-runtime/src/connection/driver.ts", async (original) => {
  const [actual, { fakeDriver }, Layer] = await Promise.all([
    original<{ readonly ConnectionDriver: Context.Key<unknown, FakeDriver> }>(),
    import("../../../test/fakeEnvironment"),
    import("effect/Layer"),
  ]);
  return { ...actual, layer: Layer.succeed(actual.ConnectionDriver, fakeDriver) };
});

vi.mock(import("~/rpc/requestLatencyState"), async (original) => ({
  ...(await original()),
  trackRpcRequestSent: () => {},
}));

vi.mock("~/state/primaryEnvironment", async (original) => {
  const [actual, { Atom }] = await Promise.all([
    original<typeof import("~/state/primaryEnvironment")>(),
    import("effect/reactivity"),
  ]);
  return {
    ...actual,
    primaryEnvironmentIdAtom: Atom.make((get) =>
      control.primary === undefined
        ? get(actual.primaryEnvironmentIdAtom)
        : (control.primary.id as EnvironmentId | null),
    ),
  };
});

vi.mock("~/environments/primary/target", async (original) => ({
  ...(await original<typeof import("~/environments/primary/target")>()),
  resolvePrimaryEnvironmentHttpUrl: (path: string) => new URL(path, window.location.origin).href,
}));

vi.mock("~/state/environments", async (original) => {
  const actual = await original<typeof import("~/state/environments")>();
  return {
    ...actual,
    usePrimaryEnvironmentId: () => {
      const real = actual.usePrimaryEnvironmentId();
      return control.primary === undefined ? real : (control.primary.id as EnvironmentId | null);
    },
  };
});

vi.mock("./ThreadChrome", async (original) => {
  const actual = await original<typeof import("./ThreadChrome")>();
  return {
    ...actual,
    ForkThreadChrome: (props: Parameters<typeof actual.ForkThreadChrome>[0]) =>
      control.bareChat ? <>{props.children}</> : <actual.ForkThreadChrome {...props} />,
  };
});

vi.mock("~/state/session", async (original) => ({
  ...(await original<typeof import("~/state/session")>()),
  readEnvironmentScope: () => true,
}));

vi.mock("~/state/use-atom-command", async (original) => {
  const actual = await original<typeof import("~/state/use-atom-command")>();
  const { threadEnvironment } = await import("~/state/threads");
  return {
    ...actual,
    useAtomCommand: ((command: Parameters<typeof actual.useAtomCommand>[0]) =>
      command === (threadEnvironment.interruptTurn as unknown)
        ? async (value: { environmentId: string; input: unknown }) => {
            control.interrupts.push(value);
            return { _tag: "Success", value: undefined };
          }
        : actual.useAtomCommand(command)) as typeof actual.useAtomCommand,
  };
});

const modesTransport: ForkOrchTransport = (_environmentId, options) =>
  Stream.concat(Stream.succeed(undefined), options.resubscribe).pipe(
    Stream.switchMap(() =>
      Stream.suspend(() => {
        const input = options.buildInput();
        const modes = control.modes as ModesState | null;
        if (modes === null) return Stream.never;
        if (modes._tag !== "Ready") return Stream.fail(new ForkStreamNotBound());
        return Stream.concat(
          Stream.make([
            input,
            {
              _tag: "modesSnapshot" as const,
              rev: 1,
              roots: [...modes.roots.values()],
              members: [...modes.members.values()],
              roles: [...modes.roles.values()],
              cooldowns: modes.cooldowns,
              truncated: modes.truncated,
            },
          ] as const),
          Stream.never,
        );
      }),
    ),
  );

function isolate(): Disposable {
  const restoreTransport = provideForkOrchTransport(modesTransport);
  const reset = () => {
    resetOpsStores();
    control.modes = null;
    control.primary = undefined;
    control.bareChat = false;
    control.interrupts = [];
    appAtomRegistry.reset();
  };
  reset();
  return {
    [Symbol.dispose]: () => {
      reset();
      restoreTransport();
    },
  };
}

const ROOT_THREAD = "thread-stop-root";

const ready = (rootIds: ReadonlyArray<string>): ModesState => ({
  _tag: "Ready",
  roots: new Map(
    rootIds.map((id) => [
      id,
      {
        threadId: ThreadId.make(id),
        maxDepth: 3,
        maxActive: 24,
        revision: 1,
        summary: { active: 0, activeScripts: 0 },
      },
    ]),
  ),
  members: new Map(),
  roles: new Map(),
  truncated: false,
  cooldowns: [],
  epoch: 0,
  memberEpochs: new Map(),
});

type StopState = "root" | "unknown" | "plain";

const modesFor = (state: StopState, threadId: string): ModesState | null =>
  state === "unknown" ? null : state === "root" ? ready([threadId]) : ready(["another-root"]);

const EXPECTED_KEEP: Record<StopState, boolean> = { root: true, unknown: true, plain: false };

const expectStopInput = (state: StopState, threadId: string) =>
  expect(control.interrupts.map((call) => call.input)).toEqual([
    EXPECTED_KEEP[state] ? { threadId, keepDelegatedTasks: true } : { threadId },
  ]);

function RootStateProbe(props: {
  readonly environmentId: string | null;
  readonly threadId: string;
  readonly testId?: string;
}) {
  const state = useOrchestrationRootState(
    props.environmentId === null
      ? null
      : { environmentId: EnvironmentId.make(props.environmentId), threadId: props.threadId },
  );
  return <output data-testid={props.testId ?? "root-state"}>{state}</output>;
}

function StopBindingProbe() {
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const loaded = keybindings.some((binding) => binding.command === "thread.stop");
  return <output data-testid="stop-binding">{loaded ? "loaded" : "pending"}</output>;
}

describe("useOrchestrationRootState", () => {
  const OTHER_ENVIRONMENT = "environment-other";
  const cases: ReadonlyArray<{
    readonly name: string;
    readonly modes: ModesState | null;
    readonly primary: string | null;
    readonly environmentId: string | null;
    readonly expected: OrchestrationRootState;
  }> = [
    {
      name: "listed root",
      modes: ready(["t"]),
      primary: "primary",
      environmentId: "primary",
      expected: "root",
    },
    {
      name: "snapshot not loaded",
      modes: null,
      primary: "primary",
      environmentId: "primary",
      expected: "unknown",
    },
    {
      name: "loaded without the thread",
      modes: ready(["x"]),
      primary: "primary",
      environmentId: "primary",
      expected: "plain",
    },
    {
      name: "loaded with no roots",
      modes: ready([]),
      primary: "primary",
      environmentId: "primary",
      expected: "plain",
    },
    {
      name: "unsupported server",
      modes: { _tag: "Unsupported" },
      primary: "primary",
      environmentId: "primary",
      expected: "plain",
    },
    {
      name: "root listed but non-primary environment",
      modes: ready(["t"]),
      primary: "primary",
      environmentId: OTHER_ENVIRONMENT,
      expected: "plain",
    },
    {
      name: "snapshot not loaded but non-primary environment",
      modes: null,
      primary: "primary",
      environmentId: OTHER_ENVIRONMENT,
      expected: "plain",
    },
    {
      name: "no primary environment",
      modes: ready(["t"]),
      primary: null,
      environmentId: "primary",
      expected: "plain",
    },
    {
      name: "no thread",
      modes: ready(["t"]),
      primary: "primary",
      environmentId: null,
      expected: "plain",
    },
  ];

  it.each(cases)("$name is $expected", async ({ modes, primary, environmentId, expected }) => {
    using _isolated = isolate();
    control.modes = modes;
    control.primary = { id: primary };
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <RootStateProbe environmentId={environmentId} threadId="t" />
      </AppAtomRegistryProvider>,
    );
    await expect.element(page.getByTestId("root-state")).toHaveTextContent(expected);
  });

  it("starts unknown, then follows the snapshot once the same registry is reused", async () => {
    using _isolated = isolate();
    control.modes = null;
    control.primary = { id: "primary" };
    await using screen = await render(
      <AppAtomRegistryProvider>
        <RootStateProbe environmentId="primary" threadId="t" />
      </AppAtomRegistryProvider>,
    );
    await expect.element(page.getByTestId("root-state")).toHaveTextContent("unknown");
    await screen.unmount();
    appAtomRegistry.reset();
    control.modes = ready(["t"]);
    await using _next = await render(
      <AppAtomRegistryProvider>
        <RootStateProbe environmentId="primary" threadId="t" />
      </AppAtomRegistryProvider>,
    );
    await expect.element(page.getByTestId("root-state")).toHaveTextContent("root");
  });
});

describe("background-work banner Stop", () => {
  const environmentId = EnvironmentId.make("primary");

  function Harness(props: { readonly threadId: string }) {
    const ref = scopeThreadRef(environmentId, ThreadId.make(props.threadId));
    const thread = { id: ref.threadId, environmentId, branch: "main", worktreePath: null };
    const lifecycle = useThreadLifecycle({
      routeThreadKey: `${environmentId}:${props.threadId}`,
      activeThread: thread as never,
      activeThreadId: ref.threadId,
      activeThreadRef: ref,
      threadDetailRef: ref,
      activeThreadKey: `${environmentId}:${props.threadId}`,
      localCheckoutBranchMismatch: null as never,
      environmentId,
      currentRouteThreadKeyRef: { current: `${environmentId}:${props.threadId}` },
      canOperateThread: true,
      clientSettingsHydrated: true,
      activeThreadShell: null,
      limitRecoveryHoldsSnooze: false,
      activeLatestRun: null as never,
      activeProjectCwd: "/repo",
      serverConfig: null,
      runtimeMode: "full-access" as never,
      isWorking: false,
      runIsLive: false,
      pendingBackgroundTasks: [{ taskId: "background-command", kind: "command" }] as never,
      turnItems: [],
      activePendingApproval: null as never,
      activePendingUserInput: null as never,
      gitStatusQuery: { refresh: () => undefined },
      composerRef: { current: { focusAtEnd: () => undefined } } as never,
      composerDraftTarget: { kind: "thread", ref } as never,
      sendInFlightRef: { current: false },
      setOptimisticUserMessages: () => undefined,
      setThreadError: () => undefined,
      clearUsageLimitsFor: () => undefined,
      beginLocalDispatch: () => undefined,
      resetLocalDispatch: () => undefined,
      scrollToEnd: () => undefined,
      persistThreadSettingsForNextTurn: async () =>
        ({ _tag: "Success", value: undefined }) as never,
    });
    return (
      <>
        <RootStateProbe environmentId={environmentId} threadId={props.threadId} />
        {lifecycle.workNow?.actions}
      </>
    );
  }

  it.each(["root", "unknown", "plain"] as const)("sends the %s thread's stop", async (state) => {
    using _isolated = isolate();
    control.modes = modesFor(state, ROOT_THREAD);
    control.primary = { id: environmentId };
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <Harness threadId={ROOT_THREAD} />
      </AppAtomRegistryProvider>,
      { router: `/${environmentId}/${ROOT_THREAD}` },
    );
    await expect.element(page.getByTestId("root-state")).toHaveTextContent(state);
    await page.getByRole("button", { name: "Stop", exact: true }).click();
    await vi.waitFor(() => expect(control.interrupts).toHaveLength(1));
    expectStopInput(state, ROOT_THREAD);
  });

  it("sends a plain stop for a root listed in a non-primary environment", async () => {
    using _isolated = isolate();
    control.modes = ready([ROOT_THREAD]);
    control.primary = { id: "elsewhere" };
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <Harness threadId={ROOT_THREAD} />
      </AppAtomRegistryProvider>,
      { router: `/${environmentId}/${ROOT_THREAD}` },
    );
    await expect.element(page.getByTestId("root-state")).toHaveTextContent("plain");
    await page.getByRole("button", { name: "Stop", exact: true }).click();
    await vi.waitFor(() => expect(control.interrupts).toHaveLength(1));
    expectStopInput("plain", ROOT_THREAD);
  });
});

describe("ChatView Stop", () => {
  const STOP_KEY = "alt+shift+x";

  async function openRunningThread(state: StopState, threadId: string, bareChat = false) {
    const isolated = isolate();
    await page.viewport(1400, 900);
    const thread = threadWithHistory(threadId, 1);
    const environment = installFakeEnvironment([thread], {
      acceptCommands: true,
      keybindings: compileResolvedKeybindingsConfig([
        ...DEFAULT_KEYBINDINGS,
        { key: STOP_KEY, command: "thread.stop" },
      ]),
    });
    control.modes = modesFor(state, threadId);
    control.bareChat = bareChat;
    __setClientSettingsForTests({
      ...DEFAULT_CLIENT_SETTINGS,
      onboardingCompletedAt: "2026-01-01T00:00:00.000Z",
    });
    const router = getRouter(
      createMemoryHistory({ initialEntries: [`/${ENVIRONMENT_ID}/${thread.id}`] }),
    );
    await router.load();
    const app = await render(
      <>
        <AppAtomRegistryProvider>
          <RootStateProbe environmentId={ENVIRONMENT_ID} threadId={threadId} />
          <StopBindingProbe />
        </AppAtomRegistryProvider>
        <AppRoot router={router} />
      </>,
      { router: false },
    );
    await expect.element(page.getByText(`Answer 0 for ${thread.id}.`)).toBeVisible();
    await expect.element(page.getByTestId("root-state")).toHaveTextContent(state);
    await expect.element(page.getByTestId("stop-binding")).toHaveTextContent("loaded");
    const running = { ...thread.runs[0]!, status: "running" as const, completedAt: null };
    await act(() => emitThreadEvent(thread.id, { type: "run.updated", payload: running }));
    await expect.element(page.getByRole("button", { name: "Stop generation" })).toBeVisible();
    return {
      [Symbol.asyncDispose]: async () => {
        await app[Symbol.asyncDispose]();
        environment[Symbol.dispose]();
        isolated[Symbol.dispose]();
      },
    };
  }

  it.each(["root", "unknown", "plain"] as const)(
    "the composer Stop button on a %s thread",
    async (state) => {
      await using _open = await openRunningThread(state, `${state}-button`);
      await page.getByRole("button", { name: "Stop generation" }).click();
      await vi.waitFor(() => expect(control.interrupts).toHaveLength(1));
      expectStopInput(state, `${state}-button`);
    },
  );

  it.each(["root", "unknown", "plain"] as const)(
    "the thread.stop keybinding on a %s thread",
    async (state) => {
      await using _open = await openRunningThread(state, `${state}-keys`, state === "root");
      await userEvent.click(page.getByTestId("composer-editor").first());
      await userEvent.keyboard("{Alt>}{Shift>}x{/Shift}{/Alt}");
      await vi.waitFor(() => expect(control.interrupts).toHaveLength(1));
      expectStopInput(state, `${state}-keys`);
    },
  );
});
