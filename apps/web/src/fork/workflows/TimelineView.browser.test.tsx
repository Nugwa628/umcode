import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { act, fakeTimers, render } from "../../../test/render";
import { getClientSettings } from "~/hooks/useSettings";
import { rightPanelHostRef, useRightPanelStore } from "~/rightPanelStore";
import type { Mutated } from "../orchestration/client";
import { TimelineView, type SteerOutcome, type SteerRequest } from "./TimelineView";
import type {
  ScriptSteerResponse,
  ScriptTimeline,
  ScriptTimelineAttempt,
  ScriptTimelineSteer,
} from "./wire";

const ENVIRONMENT = "environment-timeline" as EnvironmentId;
const ROOT = "root-timeline" as ThreadId;
const ref = scopeThreadRef(ENVIRONMENT, ROOT);

const state = vi.hoisted(() => ({ operate: true }));

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/state/session")>()),
  useEnvironmentScope: () => state.operate,
}));

const T0 = Date.parse("2026-01-01T00:00:00.000Z");
const iso = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

const attempt = (over: Partial<ScriptTimelineAttempt>): ScriptTimelineAttempt => ({
  attempt: 1,
  childRunId: null,
  threadId: null,
  model: "model-a",
  startedAt: iso(0),
  endedAt: iso(1_000),
  outcome: "completed",
  tokens: { total: 100, unknown: false },
  ...over,
});

const timeline = (over: Partial<ScriptTimeline> = {}): ScriptTimeline => ({
  version: 1,
  runId: "s1",
  startedAt: iso(0),
  endedAt: iso(12_000),
  concurrency: 2,
  phases: [
    { phase: "Plan", seq: 0, firstAt: iso(0) },
    { phase: "Fix", seq: 1, firstAt: iso(5_000) },
  ],
  calls: [
    {
      callName: "a·1",
      label: "Read files",
      phase: "Plan",
      phaseSeq: 0,
      attempts: [attempt({ threadId: "child-1", endedAt: iso(4_200) })],
    },
    {
      callName: "a·2",
      label: "Write summary",
      phase: "Fix",
      phaseSeq: 1,
      attempts: [
        attempt({
          model: null,
          startedAt: iso(5_000),
          endedAt: iso(11_000),
          tokens: { total: 0, unknown: true },
        }),
      ],
    },
  ],
  ...over,
});

const liveTimeline = () =>
  timeline({
    endedAt: null,
    calls: [
      {
        callName: "a·1",
        label: "Read files",
        phase: "Plan",
        phaseSeq: 0,
        attempts: [attempt({ startedAt: iso(0), endedAt: null, outcome: null })],
      },
      {
        callName: "a·2",
        label: "Done one",
        phase: "Plan",
        phaseSeq: 0,
        attempts: [attempt({ startedAt: iso(0), endedAt: iso(500) })],
      },
    ],
  });

const steerResponse = (over: Partial<ScriptSteerResponse>): Mutated<ScriptSteerResponse> => ({
  _tag: "Done",
  value: {
    version: 1,
    runId: "s1",
    seq: 1,
    callName: "a·1",
    attemptIndex: 0,
    childThreadId: "child-1",
    targetRunId: "a1",
    state: "steered",
    landedRunId: null,
    message: "ok",
    error: null,
    ...over,
  },
});

const steerRecord = (over: Partial<ScriptTimelineSteer>): ScriptTimelineSteer => ({
  seq: 1,
  callName: "a·1",
  attemptIndex: 1,
  childThreadId: "child-1",
  targetRunId: "a1",
  state: "queued",
  landedRunId: null,
  message: "ok",
  error: null,
  at: iso(2_000),
  updatedAt: iso(2_000),
  ...over,
});

const mount = async (
  data: ScriptTimeline,
  onSteer: (request: SteerRequest) => Promise<SteerOutcome> = async () => steerResponse({}),
  operate = true,
) => {
  state.operate = operate;
  useRightPanelStore.setState({ byThreadKey: {}, threadPanelVisibilityByThreadKey: {} });
  await page.viewport(1000, 900);
  return render(<TimelineView timeline={data} threadRef={ref} onSteer={onSteer} />);
};

const settledTimeline = (steers: ReadonlyArray<ScriptTimelineSteer>) => ({
  ...liveTimeline(),
  endedAt: iso(12_000),
  calls: [
    {
      callName: "a·1",
      label: "Read files",
      phase: "Plan",
      phaseSeq: 0,
      attempts: [attempt({ startedAt: iso(0), endedAt: iso(4_000), outcome: "completed" })],
    },
  ],
  steers,
});

const expectThreadOpened = async (screen: Awaited<ReturnType<typeof mount>>, threadId: string) => {
  const key = scopedThreadKey(rightPanelHostRef(ref));
  if (getClientSettings().sideThreadOpenTarget === "panel") {
    await expect
      .poll(
        () =>
          (useRightPanelStore.getState().byThreadKey[key]?.surfaces ?? []).filter(
            (surface) => surface.kind === "thread",
          ).length,
      )
      .toBe(1);
  } else {
    await expect.poll(() => screen.router?.state.location.pathname).toContain(threadId);
  }
};

const steerWith = async (text: string) => {
  const trigger = page.getByRole("button", { name: "Steer Read files" });
  await expect.element(trigger).toBeVisible();
  await act(() => (trigger.element() as HTMLElement).click());
  const box = page.getByRole("textbox", { name: "Steer Read files with" });
  await expect.element(box).toBeVisible();
  await box.fill(text);
  await act(() => (page.getByRole("button", { name: "Send" }).element() as HTMLElement).click());
};

describe("TimelineView header", () => {
  it("shows wall time, the longest worker and the token split per phase and model", async () => {
    await using _screen = await mount(timeline());
    await expect.element(page.getByText(/Wall time\s+12\.0s/)).toBeVisible();
    await expect.element(page.getByText(/Longest\s+Write summary \(6\.0s\)/)).toBeVisible();
    const phases = page.getByRole("group", { name: "Tokens by phase" });
    await expect.element(phases.getByText("Plan 100")).toBeVisible();
    await expect.element(phases.getByText("Fix unknown")).toBeVisible();
    const models = page.getByRole("group", { name: "Tokens by model" });
    await expect.element(models.getByText("model-a 100")).toBeVisible();
    await expect.element(models.getByText("Unknown unknown")).toBeVisible();
  });

  it("lays out one bar per attempt with its model, duration and outcome", async () => {
    await using _screen = await mount(timeline());
    await expect
      .element(page.getByRole("button", { name: "Read files · model-a · 4.2s, completed" }))
      .toBeVisible();
    await expect
      .element(page.getByRole("img", { name: "Write summary · unknown model · 6.0s, completed" }))
      .toBeVisible();
  });

  it("says so when no worker has started", async () => {
    await using _screen = await mount(timeline({ calls: [] }));
    await expect.element(page.getByText("No workers have started yet.")).toBeVisible();
  });
});

describe("TimelineView live clock", () => {
  it("grows a running bar on the shared second tick", async () => {
    using _timers = fakeTimers({ now: T0 + 5_000 });
    await using _screen = await mount(liveTimeline());
    await expect
      .element(page.getByRole("img", { name: "Read files · model-a · 5.0s, running" }))
      .toBeVisible();
    await act(() => vi.advanceTimersByTimeAsync(2_000));
    await expect
      .element(page.getByRole("img", { name: "Read files · model-a · 7.0s, running" }))
      .toBeVisible();
  });

  it("stops an unfinished bar at the run's end instead of rewinding to mount", async () => {
    using _timers = fakeTimers({ now: T0 + 5_000 });
    await using screen = await mount(liveTimeline());
    await act(() => vi.advanceTimersByTimeAsync(3_000));
    await screen.rerender(
      <TimelineView
        timeline={{ ...liveTimeline(), endedAt: iso(9_000) }}
        threadRef={ref}
        onSteer={async () => steerResponse({})}
      />,
    );
    await expect
      .element(page.getByRole("img", { name: "Read files · model-a · 9.0s, running" }))
      .toBeVisible();
  });
});

describe("TimelineView interaction", () => {
  it("opens the worker's thread from its bar, in either place", async () => {
    await using screen = await mount(timeline());
    const bar = page.getByRole("button", { name: /^Read files/ });
    await expect.element(bar).toBeVisible();
    await act(() => (bar.element() as HTMLElement).click());
    const key = scopedThreadKey(rightPanelHostRef(ref));
    if (getClientSettings().sideThreadOpenTarget === "panel") {
      await expect
        .poll(
          () =>
            (useRightPanelStore.getState().byThreadKey[key]?.surfaces ?? []).filter(
              (surface) => surface.kind === "thread",
            ).length,
        )
        .toBe(1);
    } else {
      await expect.poll(() => screen.router?.state.location.pathname).toContain("child-1");
    }
  });

  it("offers Steer only on live bars", async () => {
    await using _screen = await mount(liveTimeline());
    await expect.element(page.getByRole("button", { name: "Steer Read files" })).toBeVisible();
    expect(page.getByRole("button", { name: "Steer Done one" }).elements()).toHaveLength(0);
  });

  it("is read-only without the operate scope", async () => {
    await using _screen = await mount(liveTimeline(), undefined, false);
    await expect.element(page.getByRole("img", { name: /^Read files/ })).toBeVisible();
    expect(page.getByRole("button", { name: /^Steer/ }).elements()).toHaveLength(0);
  });

  it.each([
    [
      "steered",
      steerResponse({ state: "steered" }),
      "Steered: the worker took your text into its current turn.",
    ],
    [
      "queued",
      steerResponse({ state: "queued" }),
      "Queued to steer or follow up when the worker accepts input.",
    ],
    [
      "started_followup",
      steerResponse({ state: "started_followup" }),
      "The worker's turn had just ended; your text started a follow-up turn.",
    ],
    [
      "rejected",
      steerResponse({ state: "rejected", error: "The worker is gone." }),
      "Rejected: The worker is gone.",
    ],
    [
      "a failed request",
      { _tag: "Failed", message: "Operate scope required." } as SteerOutcome,
      "Operate scope required.",
    ],
  ])("tells the owner honestly what a steer did: %s", async (_name, outcome, text) => {
    const onSteer = vi.fn(async () => outcome);
    await using _screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    await expect.element(page.getByText(text)).toBeVisible();
    expect(onSteer).toHaveBeenCalledExactlyOnceWith({
      label: "Read files",
      text: "go left",
      callName: "a·1",
      attemptIndex: 1,
    });
  });

  it("follows a queued steer to the state the timeline records for it", async () => {
    const onSteer = vi.fn(async () => steerResponse({ seq: 7, state: "queued" }));
    await using screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    await expect.element(page.getByText(/^Queued to steer/)).toBeVisible();
    const rerender = (steers: ReadonlyArray<ScriptTimelineSteer>) =>
      screen.rerender(
        <TimelineView timeline={{ ...liveTimeline(), steers }} threadRef={ref} onSteer={onSteer} />,
      );
    await rerender([steerRecord({ seq: 7, state: "steered" })]);
    await expect.element(page.getByText(/^Steered: the worker took/)).toBeVisible();
    await rerender([
      steerRecord({ seq: 7, state: "rejected", error: "The worker is gone." }),
      steerRecord({ seq: 8, state: "steered" }),
    ]);
    await expect.element(page.getByText("Rejected: The worker is gone.")).toBeVisible();
    await rerender([steerRecord({ seq: 7, state: "started_followup", landedRunId: "f2" })]);
    await expect.element(page.getByText(/^The worker's turn had just ended/)).toBeVisible();
  });

  it("keeps the POST's answer when the timeline has no record of the steer yet", async () => {
    const onSteer = vi.fn(async () => steerResponse({ seq: 7, state: "queued" }));
    await using screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    await screen.rerender(
      <TimelineView
        timeline={{ ...liveTimeline(), steers: [steerRecord({ seq: 3, state: "steered" })] }}
        threadRef={ref}
        onSteer={onSteer}
      />,
    );
    await expect.element(page.getByText(/^Queued to steer/)).toBeVisible();
  });

  it("links a started follow-up's landed run to the worker's thread", async () => {
    const onSteer = vi.fn(async () =>
      steerResponse({
        state: "started_followup",
        landedRunId: "follow-9",
        childThreadId: "child-followup",
      }),
    );
    await using screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    const link = page.getByRole("button", { name: "Open worker thread (follow-up follow-9)" });
    await expect.element(link).toBeVisible();
    await act(() => (link.element() as HTMLElement).click());
    await expectThreadOpened(screen, "child-followup");
  });

  it("keeps the final steer result when one refresh settles the attempt and lands the follow-up", async () => {
    const onSteer = vi.fn(async () => steerResponse({ seq: 7, state: "queued" }));
    await using screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    await expect.element(page.getByText(/^Queued to steer/)).toBeVisible();
    await screen.rerender(
      <TimelineView
        timeline={settledTimeline([
          steerRecord({
            seq: 7,
            state: "started_followup",
            landedRunId: "follow-9",
            childThreadId: "child-followup",
          }),
        ])}
        threadRef={ref}
        onSteer={onSteer}
      />,
    );
    await expect.element(page.getByText(/^The worker's turn had just ended/)).toBeVisible();
    expect(page.getByText(/^Queued to steer/).elements()).toHaveLength(0);
    expect(page.getByRole("textbox", { name: "Steer Read files with" }).elements()).toHaveLength(0);
    expect(page.getByRole("button", { name: "Send" }).elements()).toHaveLength(0);
    const link = page.getByRole("button", { name: "Open worker thread (follow-up follow-9)" });
    await expect.element(link).toBeVisible();
    expect(link.element().getAttribute("data-landed-run-id")).toBe("follow-9");
    await act(() => (link.element() as HTMLElement).click());
    await expectThreadOpened(screen, "child-followup");
  });

  it("keeps the popover open across staggered refreshes when the bar settles before steers arrive", async () => {
    const onSteer = vi.fn(async () => steerResponse({ seq: 7, state: "queued" }));
    await using screen = await mount(liveTimeline(), onSteer);
    await steerWith("go left");
    await expect.element(page.getByText(/^Queued to steer/)).toBeVisible();
    await screen.rerender(
      <TimelineView timeline={settledTimeline([])} threadRef={ref} onSteer={onSteer} />,
    );
    await expect.element(page.getByText(/^Queued to steer/)).toBeVisible();
    expect(page.getByRole("textbox", { name: "Steer Read files with" }).elements()).toHaveLength(0);
    await screen.rerender(
      <TimelineView
        timeline={settledTimeline([
          steerRecord({
            seq: 7,
            state: "started_followup",
            landedRunId: "follow-9",
            childThreadId: "child-followup",
          }),
        ])}
        threadRef={ref}
        onSteer={onSteer}
      />,
    );
    await expect.element(page.getByText(/^The worker's turn had just ended/)).toBeVisible();
    const link = page.getByRole("button", { name: "Open worker thread (follow-up follow-9)" });
    await expect.element(link).toBeVisible();
    await act(() => (link.element() as HTMLElement).click());
    await expectThreadOpened(screen, "child-followup");
  });

  it("lets a settled bar's recorded steer be inspected read-only", async () => {
    await using _screen = await mount(settledTimeline([steerRecord({ seq: 3, state: "steered" })]));
    const trigger = page.getByRole("button", { name: "Steer result Read files" });
    await expect.element(trigger).toBeVisible();
    expect(page.getByRole("button", { name: "Steer Read files" }).elements()).toHaveLength(0);
    await act(() => (trigger.element() as HTMLElement).click());
    await expect.element(page.getByText(/^Steered: the worker took/)).toBeVisible();
    expect(page.getByRole("textbox", { name: "Steer Read files with" }).elements()).toHaveLength(0);
  });

  it("shows the latest recorded steer for a settled bar without the operate scope", async () => {
    await using _screen = await mount(
      settledTimeline([
        steerRecord({ seq: 3, state: "steered" }),
        steerRecord({ seq: 4, state: "rejected", error: "The worker is gone." }),
      ]),
      undefined,
      false,
    );
    const trigger = page.getByRole("button", { name: "Steer result Read files" });
    await act(() => (trigger.element() as HTMLElement).click());
    await expect.element(page.getByText("Rejected: The worker is gone.")).toBeVisible();
  });

  it("offers no steer control on a settled bar with no recorded steer", async () => {
    await using _screen = await mount(settledTimeline([]));
    await expect.element(page.getByRole("img", { name: /^Read files/ })).toBeVisible();
    expect(page.getByRole("button", { name: /^Steer/ }).elements()).toHaveLength(0);
  });
});
