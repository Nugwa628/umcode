import { describe, expect, it } from "vite-plus/test";

import { parseUmcodeSystemNote } from "./systemNote";

const LINK = "[Audit shadow passes](t3-thread://v2/env-1/thread-1)";

describe("parseUmcodeSystemNote", () => {
  it("strips the watchdog prefix, thread links and task ids from the summary", () => {
    expect(
      parseUmcodeSystemNote({
        messageId: "message:umcode-orch:quiet:thread-1:5",
        text: `[Umcode watchdog] ${LINK} is running heavy (250k tokens · 133 items). Stop it with task_cancel node:delegated-task:abc-123 if stuck.\nSecond line.`,
      }),
    ).toEqual({
      watchdog: true,
      summary:
        "Audit shadow passes is running heavy (250k tokens · 133 items). Stop it with task_cancel if stuck.",
    });
  });

  it("recognizes a plain [Umcode] note without the orchestration message id", () => {
    expect(parseUmcodeSystemNote({ messageId: "m-1", text: "\n[Umcode] Mode enabled." })).toEqual({
      watchdog: false,
      summary: "Mode enabled.",
    });
  });

  it("recognizes an orchestration message id without a prefix", () => {
    expect(
      parseUmcodeSystemNote({ messageId: "message:umcode-orch:resume:k:1", text: "Resume now." }),
    ).toEqual({ watchdog: false, summary: "Resume now." });
  });

  it("leaves other server messages alone", () => {
    expect(parseUmcodeSystemNote({ messageId: "m-1", text: "Build finished." })).toBeNull();
    expect(parseUmcodeSystemNote({ messageId: "m-1", text: "[Umcode watchdogs] x" })).toBeNull();
  });
});
