import { resolveComposerDispatchMode } from "@t3tools/client-runtime/state/composer-dispatch";
import { describe, expect, it } from "vite-plus/test";

import { resolveComposerSendPresentation } from "./composerSendPresentation";

const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  canRestart: false,
  approvalRedirect: null,
  followUpBehavior: "queue",
  deliveryDeferred: false,
} as const;

describe("resolveComposerSendPresentation", () => {
  it("shows the outbox action when delivery is deferred", () => {
    const presentation = resolveComposerSendPresentation({ ...idle, deliveryDeferred: true });
    expect(presentation.label).toBe("Queue");
    expect(presentation.icon).toBe("tray.and.arrow.up");
    expect(resolveComposerSendPresentation(idle).icon).toBe("arrow.up");
  });

  it("dispatches a busy thread that cannot steer as a queue, and an idle one as a start", () => {
    const busy = { running: true, alternateModifier: false, activeTurnDefault: "steer" } as const;
    expect(resolveComposerDispatchMode({ ...busy, canSteer: false })).toBe("queue");
    expect(resolveComposerDispatchMode({ ...busy, canSteer: true })).toBe("steer");
    expect(resolveComposerDispatchMode({ ...busy, running: false, canSteer: false })).toBe("start");
  });

  it("never promises steering the provider cannot do", () => {
    const presentation = resolveComposerSendPresentation({
      ...idle,
      running: true,
      canSteer: false,
      followUpBehavior: "steer",
    });

    expect(presentation.label).toBe("Queue");
    expect(presentation.action).toBe("queue");
    expect(presentation.alternate).toBeNull();
    expect(presentation.offersFollowUpChoice).toBe(false);
  });

  it("offers steer, queue and restart as the running choices", () => {
    const running = { ...idle, running: true, canSteer: true, followUpBehavior: "steer" } as const;
    const withRestart = resolveComposerSendPresentation({ ...running, canRestart: true });
    expect(withRestart.menuActions).toEqual(["steer", "queue", "restart"]);
    expect(withRestart.offersFollowUpChoice).toBe(true);

    const withoutRestart = resolveComposerSendPresentation(running);
    expect(withoutRestart.menuActions).toEqual(["steer", "queue"]);
    expect(withoutRestart.offersFollowUpChoice).toBe(true);
  });

  it("offers restart beside queue when the provider cannot steer", () => {
    const running = { ...idle, running: true, canSteer: false } as const;
    const presentation = resolveComposerSendPresentation({ ...running, canRestart: true });
    expect(presentation.action).toBe("queue");
    expect(presentation.menuActions).toEqual(["queue", "restart"]);
    expect(presentation.offersFollowUpChoice).toBe(true);
    expect(resolveComposerSendPresentation(running).menuActions).toEqual(["queue"]);
  });

  it("names the approval redirect and hides the choice menu", () => {
    const running = {
      ...idle,
      running: true,
      canSteer: true,
      canRestart: true,
      followUpBehavior: "queue",
    } as const;
    const decline = resolveComposerSendPresentation({ ...running, approvalRedirect: "decline" });
    expect(decline.label).toBe("Decline & send");
    expect(decline.icon).toBe("arrow.turn.left.up");
    expect(decline.action).toBe("steer");
    expect(decline.menuActions).toEqual([]);
    expect(decline.offersFollowUpChoice).toBe(false);

    const feedback = resolveComposerSendPresentation({ ...running, approvalRedirect: "feedback" });
    expect(feedback.label).toBe("Decline with feedback");
    expect(feedback.offersFollowUpChoice).toBe(false);
  });

  it("queues an approval redirect when the running turn cannot be steered", () => {
    const running = { ...idle, running: true, canSteer: false } as const;
    const decline = resolveComposerSendPresentation({ ...running, approvalRedirect: "decline" });
    expect(decline.label).toBe("Decline & send");
    expect(decline.action).toBe("queue");
    expect(decline.menuActions).toEqual([]);
    expect(decline.offersFollowUpChoice).toBe(false);

    const feedback = resolveComposerSendPresentation({ ...running, approvalRedirect: "feedback" });
    expect(feedback.label).toBe("Decline with feedback");
    expect(feedback.action).toBe("queue");
  });
});
