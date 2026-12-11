import { describe, expect, it } from "vite-plus/test";

import { isUnreadSteer, resolveUserMessageIntentBadge } from "./userMessageIntentBadge";

describe("resolveUserMessageIntentBadge", () => {
  it("adds the interrupt hint only to an interruptible unread steer", () => {
    const interruptible = resolveUserMessageIntentBadge("steer", true, true);
    expect(interruptible?.label).toBe("Steer · waiting to be read");
    expect(interruptible?.accessibilityHint).toBe("Tap to interrupt and deliver it now");

    expect(resolveUserMessageIntentBadge("steer", true, false)?.accessibilityHint).toBeUndefined();
    expect(
      resolveUserMessageIntentBadge("promoted_queued_to_steer", true, true)?.accessibilityHint,
    ).toBe("Tap to interrupt and deliver it now");
  });

  it("gives a read steer no hint even when flagged interruptible", () => {
    const read = resolveUserMessageIntentBadge("steer", false, true);
    expect(read?.label).toBe("Steer");
    expect(read?.accessibilityHint).toBeUndefined();
  });

  it("shows no badge for turn-starting or queued messages", () => {
    expect(resolveUserMessageIntentBadge("turn_start", true, true)).toBeNull();
    expect(resolveUserMessageIntentBadge("queued_turn")).toBeNull();
    expect(resolveUserMessageIntentBadge(undefined, true, true)).toBeNull();
  });
});

describe("isUnreadSteer", () => {
  it("is true only for unread steers", () => {
    expect(isUnreadSteer("steer", true)).toBe(true);
    expect(isUnreadSteer("promoted_queued_to_steer", true)).toBe(true);
    expect(isUnreadSteer("steer", false)).toBe(false);
    expect(isUnreadSteer("queued_turn", true)).toBe(false);
    expect(isUnreadSteer(undefined, true)).toBe(false);
  });
});
