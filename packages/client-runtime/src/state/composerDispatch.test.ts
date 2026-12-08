import { expect, it } from "vite-plus/test";

import {
  alternateComposerDispatchAction,
  compactionBlocksSteering,
  composerRunsDraftLocally,
  resolveComposerDispatchMode,
} from "./composerDispatch.ts";

it("queues a running-turn follow-up by default and steers on the alternate", () => {
  const running = { running: true, alternateModifier: false };
  expect(resolveComposerDispatchMode(running)).toBe("queue");
  expect(resolveComposerDispatchMode({ ...running, alternateModifier: true })).toBe("steer");
  expect(resolveComposerDispatchMode({ ...running, activeTurnDefault: "steer" })).toBe("steer");
  expect(resolveComposerDispatchMode({ ...running, activeTurnDefault: "restart" })).toBe("restart");
  expect(resolveComposerDispatchMode({ ...running, canSteer: false })).toBe("queue");
  expect(alternateComposerDispatchAction()).toBe("steer");
});

it("redirects an approval with a steer and restarts on an explicit interrupt", () => {
  const running = { running: true, alternateModifier: false };
  for (const alternateModifier of [false, true]) {
    for (const interrupt of [false, true]) {
      expect(
        resolveComposerDispatchMode({
          ...running,
          alternateModifier,
          interrupt,
          approvalRedirect: true,
          activeTurnDefault: "queue",
        }),
      ).toBe("steer");
    }
  }
  expect(resolveComposerDispatchMode({ ...running, interrupt: true })).toBe("restart");
  expect(
    resolveComposerDispatchMode({ ...running, alternateModifier: true, interrupt: true }),
  ).toBe("restart");
  expect(
    resolveComposerDispatchMode({
      ...running,
      canSteer: false,
      approvalRedirect: true,
      interrupt: true,
    }),
  ).toBe("queue");
  expect(resolveComposerDispatchMode({ ...running, canSteer: false, approvalRedirect: true })).toBe(
    "queue",
  );
  expect(resolveComposerDispatchMode({ ...running, canSteer: true, approvalRedirect: true })).toBe(
    "steer",
  );
  expect(resolveComposerDispatchMode({ ...running, canSteer: false, interrupt: true })).toBe(
    "restart",
  );
  expect(
    resolveComposerDispatchMode({
      ...running,
      alternateModifier: true,
      canSteer: false,
      interrupt: true,
    }),
  ).toBe("restart");
  expect(
    resolveComposerDispatchMode({
      running: false,
      alternateModifier: false,
      approvalRedirect: true,
    }),
  ).toBe("start");
});

it("starts an idle thread immediately regardless of modifier or default", () => {
  expect(resolveComposerDispatchMode({ running: false, alternateModifier: false })).toBe("start");
  expect(
    resolveComposerDispatchMode({
      running: false,
      alternateModifier: true,
      activeTurnDefault: "steer",
    }),
  ).toBe("start");
});

it("blocks steering for explicit compaction, and for automatic compaction unless the provider takes steers then", () => {
  const during = (
    text: string | undefined,
    attachments: ReadonlyArray<unknown> = [],
    steersDuringCompaction = true,
  ) =>
    compactionBlocksSteering({
      compactCommandIsActive: false,
      compactionRunning: true,
      steersDuringCompaction,
      run: { userMessageId: "user" },
      messages: [
        ...(text === undefined ? [] : [{ id: "user", text, attachments }]),
        { id: "later", text: "/compact" },
      ],
    });

  for (const text of ["/compact", "  /COMPACT  ", "/compact keep the debugging notes"]) {
    expect(during(text)).toBe(true);
  }
  for (const text of ["Read the code", "/compactify", "please /compact", undefined]) {
    expect(during(text)).toBe(false);
  }
  expect(during("/compact", [{}])).toBe(false);
  expect(during("Read the code", [], false)).toBe(true);

  expect(
    compactionBlocksSteering({
      compactCommandIsActive: true,
      compactionRunning: false,
      steersDuringCompaction: true,
      run: undefined,
      messages: undefined,
    }),
  ).toBe(true);
  expect(
    compactionBlocksSteering({
      compactCommandIsActive: false,
      compactionRunning: false,
      steersDuringCompaction: false,
      run: { userMessageId: "user" },
      messages: [{ id: "user", text: "/compact" }],
    }),
  ).toBe(false);
});

it("treats only the commands the composer runs itself as local", () => {
  const none = {
    holdsOnlyText: true,
    sideChat: false,
    usageLimits: false,
    codexFeedback: false,
    freshSession: false,
  };
  const all = {
    ...none,
    sideChat: true,
    usageLimits: true,
    codexFeedback: true,
    freshSession: true,
  };
  for (const text of ["/btw why?", "/usage-limits", "/feedback slow", "/clear"]) {
    expect(composerRunsDraftLocally({ ...all, text })).toBe(true);
    expect(composerRunsDraftLocally({ ...none, text })).toBe(false);
  }
  expect(composerRunsDraftLocally({ ...all, text: "fix the bug" })).toBe(false);
  expect(composerRunsDraftLocally({ ...all, holdsOnlyText: false, text: "/clear" })).toBe(false);
  expect(composerRunsDraftLocally({ ...all, holdsOnlyText: false, text: "/side why?" })).toBe(true);
});
