import { resolveComposerDispatchMode } from "@t3tools/client-runtime/state/composer-dispatch";
import { describe, expect, it } from "vite-plus/test";

import { resolveComposerSendPresentation } from "./composerSendPresentation";

const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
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
});
