import "~/index.css";

import type { ComponentProps } from "react";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";
import { act, fakeTimers, render } from "../../../test/render";

vi.mock("~/hooks/useSettings", () => ({
  useEnvironmentIdentificationMode: () => "none",
  useClientSettings: () => false,
}));
vi.mock("../SidebarStageBackdrop", () => ({
  StageBackdropButtonArt: () => null,
  useSidebarStageBackdropVariant: () => null,
}));

import { CollapsedComposerStopAction, ComposerPrimaryActions } from "./ComposerPrimaryActions";

function setup() {
  return {
    compact: true,
    canOperateThread: true,
    pendingAction: null,
    isRunning: true,
    canInterrupt: true,
    canResume: false,
    isSendBusy: false,
    sendDisabledReason: null,
    isEnvironmentUnavailable: false,
    isPreparingWorktree: false,
    hasSendableContent: false,
    onPreviousPendingQuestion: vi.fn(),
    onInterrupt: vi.fn(),
    onResume: vi.fn(),
    onSubmitMessage: vi.fn(),
  } satisfies ComponentProps<typeof ComposerPrimaryActions>;
}

it.each(["resume", "draft", "question"] as const)(
  "keeps repeat Stop clicks from reaching the action that replaces it (%s)",
  async (mode) => {
    const props = setup();
    const submit = vi.fn();
    const pendingAction =
      mode === "question"
        ? {
            questionIndex: 0,
            isLastQuestion: true,
            canAdvance: true,
            isResponding: false,
            isComplete: true,
          }
        : null;
    const view = (overrides: Partial<ComponentProps<typeof ComposerPrimaryActions>> = {}) => (
      <form
        style={{ display: "flex", justifyContent: "flex-end", width: "400px" }}
        onSubmit={(event) => {
          event.preventDefault();
          submit();
        }}
      >
        <ComposerPrimaryActions {...props} pendingAction={pendingAction} {...overrides} />
      </form>
    );
    await using screen = await render(view());
    using _timers = fakeTimers();
    const stop = screen
      .getByRole("button", { name: "Stop generation" })
      .element() as HTMLButtonElement;
    const { x, y, width, height } = stop.getBoundingClientRect();
    const target = () =>
      document.elementFromPoint(x + width / 2, y + height / 2)?.closest("button");
    await act(() => stop.click());
    await act(() =>
      (
        screen.getByRole("button", { name: "Stopping", exact: true }).element() as HTMLButtonElement
      ).click(),
    );
    expect(screen.getByRole("button", { name: "Stopping", exact: true }).element()).toBeDisabled();
    expect(props.onInterrupt).toHaveBeenCalledTimes(1);
    await screen.rerender(
      view({
        isRunning: false,
        canInterrupt: false,
        canResume: true,
        hasSendableContent: mode === "draft",
      }),
    );
    const action = { resume: "Resume thread", draft: "Submit message", question: "Submit" }[mode];
    expect(screen.getByRole("button", { name: "Stop generation" }).query()).toBeNull();
    expect(target()).toBe(screen.getByRole("button", { name: action, exact: true }).element());
    await act(() => {
      for (let i = 0; i < 20; i++) target()?.click();
    });
    await act(() => vi.advanceTimersByTime(499));
    await act(() => target()?.click());
    expect(props.onResume).not.toHaveBeenCalled();
    expect(props.onSubmitMessage).not.toHaveBeenCalled();
    expect(submit).not.toHaveBeenCalled();
    await act(() => vi.advanceTimersByTime(1));
    await act(() => target()?.click());
    expect(
      { resume: props.onResume, draft: props.onSubmitMessage, question: submit }[mode],
    ).toHaveBeenCalledTimes(1);
    await screen.rerender(view());
    expect(screen.getByRole("button", { name: "Stop generation" }).element()).toBeEnabled();
  },
);

it("allows retry after ten seconds and protects a late stop", async () => {
  const props = setup();
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  using _timers = fakeTimers();
  await act(() =>
    (
      screen.getByRole("button", { name: "Stop generation" }).element() as HTMLButtonElement
    ).click(),
  );
  await act(() => vi.advanceTimersByTime(9_999));
  expect(screen.getByRole("button", { name: "Stopping", exact: true }).element()).toBeDisabled();
  await act(() => vi.advanceTimersByTime(1));
  await act(() =>
    (
      screen.getByRole("button", { name: "Stop generation" }).element() as HTMLButtonElement
    ).click(),
  );
  await screen.rerender(
    <ComposerPrimaryActions {...props} isRunning={false} canInterrupt={false} canResume />,
  );
  await act(() =>
    (screen.getByRole("button", { name: "Resume thread" }).element() as HTMLButtonElement).click(),
  );
  expect(props.onInterrupt).toHaveBeenCalledTimes(2);
  expect(props.onResume).not.toHaveBeenCalled();
});

it("keeps Stop pending across a permission failure", async () => {
  const props = setup();
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  await act(() =>
    (
      screen.getByRole("button", { name: "Stop generation" }).element() as HTMLButtonElement
    ).click(),
  );
  await screen.rerender(
    <ComposerPrimaryActions {...props} canOperateThread={false} canInterrupt={false} />,
  );
  await screen.rerender(<ComposerPrimaryActions {...props} />);
  await expect
    .element(screen.getByRole("button", { name: "Stopping", exact: true }))
    .toBeDisabled();
  expect(props.onInterrupt).toHaveBeenCalledTimes(1);
});

it("keeps a pending stop when the run id clears and resets it for a different run", async () => {
  const props = setup();
  await using screen = await render(<ComposerPrimaryActions {...props} runId="first" />);
  await act(() =>
    (
      screen.getByRole("button", { name: "Stop generation" }).element() as HTMLButtonElement
    ).click(),
  );
  await screen.rerender(<ComposerPrimaryActions {...props} runId={null} />);
  expect(screen.getByRole("button", { name: "Stopping", exact: true }).element()).toBeDisabled();
  await screen.rerender(<ComposerPrimaryActions {...props} runId="second" />);
  expect(screen.getByRole("button", { name: "Stop generation" }).element()).toBeEnabled();
});

it("swaps the collapsed composer's send button for Stop while a turn can be stopped", async () => {
  const onInterrupt = vi.fn();
  const collapsed = (overrides: { canInterrupt?: boolean; hasSendableContent?: boolean } = {}) => (
    <CollapsedComposerStopAction
      canOperateThread
      canInterrupt={overrides.canInterrupt ?? true}
      runId="run"
      hasSendableContent={overrides.hasSendableContent ?? false}
      isEditingQueuedMessage={false}
      onInterrupt={onInterrupt}
    >
      <button type="button">Send message</button>
    </CollapsedComposerStopAction>
  );
  await using screen = await render(collapsed({ hasSendableContent: true }));
  await expect.element(screen.getByRole("button", { name: "Send message" })).toBeVisible();
  await screen.rerender(collapsed());
  await act(() =>
    (
      screen.getByRole("button", { name: "Stop generation" }).element() as HTMLButtonElement
    ).click(),
  );
  expect(onInterrupt).toHaveBeenCalledTimes(1);
  await expect
    .element(screen.getByRole("button", { name: "Stopping", exact: true }))
    .toBeDisabled();
  await screen.rerender(collapsed({ canInterrupt: false }));
  await expect.element(screen.getByRole("button", { name: "Send message" })).toBeVisible();
});

it("previews Steer only for the modifier that sends the alternate action on macOS", async () => {
  using _platform = (() => {
    const spy = vi.spyOn(navigator, "platform", "get").mockReturnValue("MacIntel");
    return { [Symbol.dispose]: () => spy.mockRestore() };
  })();
  const props = { ...setup(), followUpBehavior: "queue" as const, hasSendableContent: true };
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  const press = (type: "keydown" | "keyup", key: string) =>
    act(() => {
      window.dispatchEvent(new KeyboardEvent(type, { key, bubbles: true }));
    });
  await expect.element(screen.getByRole("button", { name: "Queue message" })).toBeVisible();

  await press("keydown", "Control");
  // Ctrl+Enter resolves no binding on macOS, so it queues; the button must not promise Steer.
  await expect.element(screen.getByRole("button", { name: "Queue message" })).toBeVisible();
  await press("keyup", "Control");

  await press("keydown", "Meta");
  await expect.element(screen.getByRole("button", { name: "Steer message" })).toBeVisible();
  await press("keyup", "Meta");
});

it.each([
  [
    "decline",
    "Decline & send",
    "Declines the pending request and sends this message to the agent now",
  ],
  [
    "feedback",
    "Decline with feedback",
    "Declines the pending request with this message as feedback",
  ],
] as const)(
  "labels the send button for an approval redirect (%s) over queue and steer",
  async (approvalRedirect, label, tooltip) => {
    const props = {
      ...setup(),
      followUpBehavior: "queue" as const,
      hasSendableContent: true,
      canRestart: true,
      approvalRedirect,
    };
    await using screen = await render(<ComposerPrimaryActions {...props} />);
    const send = screen.getByRole("button", { name: label });
    await expect.element(send).toBeVisible();
    await send.hover();
    await expect.element(screen.getByText(tooltip)).toBeVisible();
    expect(screen.getByRole("button", { name: "Queue message" }).query()).toBeNull();
  },
);

it("previews Interrupt & send while Alt is held, only where a restart is possible", async () => {
  const props = { ...setup(), followUpBehavior: "queue" as const, hasSendableContent: true };
  await using screen = await render(<ComposerPrimaryActions {...props} canRestart />);
  const press = (type: "keydown" | "keyup", key: string) =>
    act(() => {
      window.dispatchEvent(new KeyboardEvent(type, { key, bubbles: true }));
    });
  await expect.element(screen.getByRole("button", { name: "Queue message" })).toBeVisible();
  await press("keydown", "Alt");
  const send = screen.getByRole("button", { name: "Interrupt & send" });
  await expect.element(send).toBeVisible();
  expect(send.element().querySelector("svg.lucide-zap")).not.toBeNull();
  await press("keyup", "Alt");
  await expect.element(screen.getByRole("button", { name: "Queue message" })).toBeVisible();

  await screen.rerender(<ComposerPrimaryActions {...props} canRestart={false} />);
  await press("keydown", "Alt");
  await expect.element(screen.getByRole("button", { name: "Queue message" })).toBeVisible();
  await press("keyup", "Alt");

  await screen.rerender(
    <ComposerPrimaryActions {...props} canRestart approvalRedirect="decline" />,
  );
  await press("keydown", "Alt");
  await expect.element(screen.getByRole("button", { name: "Decline & send" })).toBeVisible();
  await press("keyup", "Alt");
});

it("hints how to interrupt and send in the tooltip when a restart is possible", async () => {
  const props = {
    ...setup(),
    followUpBehavior: "queue" as const,
    hasSendableContent: true,
    canRestart: true,
    interruptShortcutLabel: "Alt+Enter",
  };
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  await screen.getByRole("button", { name: "Queue message" }).hover();
  await expect.element(page.getByText("Click to queue", { exact: false })).toBeVisible();
  await expect
    .element(
      page.getByText(
        /Alt-click or Alt\+Enter to interrupt and send|⌥-click or Alt\+Enter to interrupt and send/,
      ),
    )
    .toBeVisible();
});

it.each([
  {
    name: "steer and restart",
    canSteer: true,
    canRestart: true,
    items: ["Steer", "Queue", "Interrupt & send"],
  },
  { name: "steer only", canSteer: true, canRestart: false, items: ["Steer", "Queue"] },
  {
    name: "restart only",
    canSteer: false,
    canRestart: true,
    items: ["Queue", "Interrupt & send"],
  },
] as const)(
  "opens a send mode menu on right click with $name",
  async ({ canSteer, canRestart, items }) => {
    const onSubmitWithMode = vi.fn();
    const props = {
      ...setup(),
      followUpBehavior: "queue" as const,
      hasSendableContent: true,
      canSteer,
      canRestart,
      interruptShortcutLabel: "Alt+Enter",
      onSubmitWithMode,
    };
    await using screen = await render(<ComposerPrimaryActions {...props} />);
    await screen.getByRole("button", { name: /message|send/i }).click({ button: "right" });
    for (const item of items) {
      await expect
        .element(page.getByRole("menuitem", { name: new RegExp(`^${item}`) }))
        .toBeVisible();
    }
    expect(page.getByRole("menuitem").elements()).toHaveLength(items.length);
    await page.getByRole("menuitem", { name: new RegExp(`^${items.at(-1)}`) }).click();
    expect(onSubmitWithMode).toHaveBeenCalledWith(
      items.at(-1) === "Interrupt & send" ? "restart" : "queue",
    );
    expect(props.onSubmitMessage).not.toHaveBeenCalled();
  },
);

it.each([
  { name: "an approval redirect", overrides: { approvalRedirect: "decline" as const } },
  { name: "an empty draft", overrides: { hasSendableContent: false } },
  { name: "an edited queued message", overrides: { isEditingQueuedMessage: true } },
  { name: "no running turn", overrides: { isRunning: false } },
])("offers no send mode menu for $name", async ({ overrides }) => {
  const props = {
    ...setup(),
    canInterrupt: false,
    hasSendableContent: true,
    canRestart: true,
    onSubmitWithMode: vi.fn(),
    ...overrides,
  };
  await using _screen = await render(<ComposerPrimaryActions {...props} />);
  const send = document.querySelector<HTMLButtonElement>("button[type=submit]");
  expect(send).not.toBeNull();
  const event = new MouseEvent("contextmenu", { bubbles: true, cancelable: true });
  await act(() => {
    send?.dispatchEvent(event);
  });
  expect(event.defaultPrevented).toBe(false);
  expect(page.getByRole("menuitem").query()).toBeNull();
});

it.each([
  ["decline", "Decline & send"],
  ["feedback", "Decline with feedback"],
] as const)(
  "labels an approval redirect (%s) even when the provider cannot steer",
  async (approvalRedirect, label) => {
    const props = {
      ...setup(),
      hasSendableContent: true,
      canSteer: false,
      canRestart: true,
      approvalRedirect,
    };
    await using screen = await render(<ComposerPrimaryActions {...props} />);
    const send = screen.getByRole("button", { name: label });
    await expect.element(send).toBeVisible();
    expect(send.element().querySelector("svg.lucide-corner-up-right")).not.toBeNull();
    expect(send.element().querySelector("svg.lucide-list-plus")).toBeNull();
    expect(screen.getByRole("button", { name: "Queue message" }).query()).toBeNull();
  },
);

it("hints how to interrupt and send when the provider cannot steer but can restart", async () => {
  const props = {
    ...setup(),
    hasSendableContent: true,
    canSteer: false,
    canRestart: true,
    interruptShortcutLabel: "Alt+Enter",
  };
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  await screen.getByRole("button", { name: "Queue message" }).hover();
  await expect.element(page.getByText("Queue message", { exact: true })).toBeVisible();
  await expect
    .element(
      page.getByText(
        /Alt-click or Alt\+Enter to interrupt and send|⌥-click or Alt\+Enter to interrupt and send/,
      ),
    )
    .toBeVisible();
  expect(page.getByText("Click to queue", { exact: false }).query()).toBeNull();
});

it("does not reopen the send menu on a later turn after it was open when the turn ended", async () => {
  const props = {
    ...setup(),
    followUpBehavior: "queue" as const,
    hasSendableContent: true,
    canRestart: true,
    onSubmitWithMode: vi.fn(),
  };
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  await screen.getByRole("button", { name: /message|send/i }).click({ button: "right" });
  await expect.element(page.getByRole("menuitem", { name: /^Queue/ })).toBeVisible();
  await screen.rerender(
    <ComposerPrimaryActions {...props} isRunning={false} canInterrupt={false} />,
  );
  await screen.rerender(<ComposerPrimaryActions {...props} />);
  await expect.element(screen.getByRole("button", { name: /message|send/i })).toBeVisible();
  expect(page.getByRole("menuitem").query()).toBeNull();
});

it("closes the send menu when choosing a mode clears the draft", async () => {
  const onSubmitWithMode = vi.fn();
  const props = {
    ...setup(),
    followUpBehavior: "queue" as const,
    hasSendableContent: true,
    onSubmitWithMode,
  };
  await using screen = await render(<ComposerPrimaryActions {...props} />);
  await screen.getByRole("button", { name: /message|send/i }).click({ button: "right" });
  await page.getByRole("menuitem", { name: /^Queue/ }).click();
  expect(onSubmitWithMode).toHaveBeenCalledWith("queue");
  await screen.rerender(<ComposerPrimaryActions {...props} hasSendableContent={false} />);
  await screen.rerender(<ComposerPrimaryActions {...props} />);
  expect(page.getByRole("menuitem").query()).toBeNull();
});
