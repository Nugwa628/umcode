import {
  alternateComposerDispatchAction,
  type ActiveTurnComposerAction,
  type ApprovalRedirect,
} from "@t3tools/client-runtime/state/composer-dispatch";
import { msg, type Msg } from "gt-react-native";

import { m, type MessageResolver } from "../../i18n/messages";

import type { FollowUpBehavior } from "../../lib/followUpBehavior";

export interface ComposerSendPresentation {
  readonly label: string;
  readonly icon:
    | "arrow.up"
    | "tray.and.arrow.up"
    | "checkmark"
    | "list.number"
    | "arrow.turn.left.up";
  readonly action: ActiveTurnComposerAction | null;
  readonly alternate: ActiveTurnComposerAction | null;
  readonly menuActions: ReadonlyArray<ActiveTurnComposerAction>;
  readonly offersFollowUpChoice: boolean;
}

const ACTION_LABEL: Record<ActiveTurnComposerAction, string | Msg> = {
  queue: msg({ context: "verb, sends the message after the current turn" })`Queue`,
  steer: msg({ context: "verb, sends the message into the running turn" })`Steer`,
  restart: msg({ context: "verb, restarts the turn with the message" })`Restart`,
};

export function resolveComposerSendPresentation(
  input: {
    readonly editingQueuedMessage: boolean;
    readonly running: boolean;
    readonly canSteer: boolean;
    readonly canRestart: boolean;
    readonly approvalRedirect: ApprovalRedirect | null;
    readonly followUpBehavior: FollowUpBehavior;
    readonly deliveryDeferred: boolean;
  },
  resolve: MessageResolver = m,
): ComposerSendPresentation {
  if (input.editingQueuedMessage) {
    return {
      label: resolve(msg("Update queued message")),
      icon: "checkmark",
      action: null,
      alternate: null,
      menuActions: [],
      offersFollowUpChoice: false,
    };
  }
  if (!input.running) {
    return {
      label: input.deliveryDeferred
        ? resolve(ACTION_LABEL.queue)
        : resolve(msg({ context: "verb, sends the message" })`Send`),
      icon: input.deliveryDeferred ? "tray.and.arrow.up" : "arrow.up",
      action: null,
      alternate: null,
      menuActions: [],
      offersFollowUpChoice: false,
    };
  }
  if (input.approvalRedirect !== null) {
    return {
      label: resolve(
        input.approvalRedirect === "feedback"
          ? msg("Decline with feedback")
          : msg("Decline & send"),
      ),
      icon: "arrow.turn.left.up",
      action: input.canSteer ? "steer" : "queue",
      alternate: null,
      menuActions: [],
      offersFollowUpChoice: false,
    };
  }
  const action: ActiveTurnComposerAction = input.canSteer ? input.followUpBehavior : "queue";
  const alternate = input.canSteer ? alternateComposerDispatchAction(action) : null;
  const menuActions = [
    action,
    ...(alternate === null ? [] : [alternate]),
    ...(input.canRestart ? (["restart"] as const) : []),
  ];
  return {
    label: resolve(ACTION_LABEL[action]),
    icon: action === "steer" ? "arrow.turn.left.up" : "list.number",
    action,
    alternate,
    menuActions,
    offersFollowUpChoice: menuActions.length > 1,
  };
}
