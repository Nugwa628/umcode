import type { OrchestrationV2UserMessageInputIntent } from "@t3tools/contracts";
import { msg } from "gt-react-native";

import { m, type MessageResolver } from "../../i18n/messages";

export interface UserMessageIntentBadgePresentation {
  readonly label: string;
  readonly accessibilityLabel: string;
  /** Set when the unread steer can be delivered now by interrupting the run. */
  readonly accessibilityHint?: string;
}

export function isUnreadSteer(
  intent: OrchestrationV2UserMessageInputIntent | undefined,
  unread: boolean,
): boolean {
  return unread && (intent === "steer" || intent === "promoted_queued_to_steer");
}

export function resolveUserMessageIntentBadge(
  intent: OrchestrationV2UserMessageInputIntent | undefined,
  unread = false,
  interruptible = false,
  resolve: MessageResolver = m,
): UserMessageIntentBadgePresentation | null {
  if (isUnreadSteer(intent, unread)) {
    return {
      label: resolve(msg("Steer · waiting to be read")),
      accessibilityLabel: resolve(
        msg("Steer waiting for the agent to read it after the running command finishes"),
      ),
      ...(interruptible
        ? { accessibilityHint: resolve(msg("Tap to interrupt and deliver it now")) }
        : {}),
    };
  }
  switch (intent) {
    case "steer":
      return {
        label: resolve(msg({ context: "badge, message sent into the running turn" })`Steer`),
        accessibilityLabel: resolve(msg("Steered the active turn")),
      };
    case "promoted_queued_to_steer":
      return {
        label: resolve(msg({ context: "badge, message sent into the running turn" })`Steer`),
        accessibilityLabel: resolve(
          msg("Originally queued, then promoted to steer the active turn"),
        ),
      };
    case "queued_turn":
    case "turn_start":
    case undefined:
      return null;
  }
}
