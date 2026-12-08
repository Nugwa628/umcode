const PREFIX = /^\[Umcode(?:\s+watchdog)?\]\s*/;
const WATCHDOG_PREFIX = /^\[Umcode\s+watchdog\]/;
const MARKDOWN_THREAD_LINK = /\[([^\]]*)\]\(<?t3-thread:\/\/[^)>]*>?\)/g;
const BARE_THREAD_LINK = /<t3-thread:\/\/[^>\s]*>/g;
const TASK_ID = /\s*\bnode:delegated-task:\S+/g;

export interface UmcodeSystemNote {
  readonly watchdog: boolean;
  readonly summary: string;
}

/** Server-delivered orchestration notes fold to one line; any other server message stays a full bubble. */
export function parseUmcodeSystemNote(input: {
  readonly messageId: string;
  readonly text: string;
}): UmcodeSystemNote | null {
  const text = input.text.trimStart();
  if (!input.messageId.startsWith("message:umcode-orch:") && !PREFIX.test(text)) return null;
  const summary = text
    .replace(PREFIX, "")
    .replace(MARKDOWN_THREAD_LINK, (_match, title: string) => title.trim() || "thread")
    .replace(BARE_THREAD_LINK, "thread")
    .replace(TASK_ID, "")
    .split(/\r?\n/)
    .find((line) => line.trim().length > 0)
    ?.replace(/\s+/g, " ")
    .trim();
  return { watchdog: WATCHDOG_PREFIX.test(text), summary: summary ?? "" };
}
