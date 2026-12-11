import { useAtomValue } from "@effect/atom-react";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { unreadSteerInterruptible } from "@t3tools/client-runtime/state/thread-workflows";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type MessageId,
  type ThreadId,
} from "@t3tools/contracts";
import type { OrchestrationV2UserMessageInputIntent } from "@t3tools/contracts";
import { msg, useGT, useMessages } from "gt-react-native";
import { useState } from "react";
import { Pressable, View, type ColorValue } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppActivityIndicator } from "../../components/ui/AppActivityIndicator";
import { AppText as Text } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { Menu } from "../../components/ui/Menu";
import { useEnvironmentServerConfig } from "../../state/entities";
import { useEnvironmentScope } from "../../state/session";
import { environmentThreadDetails, threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import {
  resolveUserMessageIntentBadge,
  type UserMessageIntentBadgePresentation,
} from "./userMessageIntentBadge";

const INTERRUPT_ACTION_ID = "interrupt";

export function IntentBadgeView(props: {
  readonly badge: UserMessageIntentBadgePresentation;
  readonly iconColor: ColorValue;
  readonly pending?: boolean;
  /** Rendered inside a pressable that owns the accessibility node. */
  readonly interactive?: boolean;
}) {
  return (
    <View
      {...(props.interactive
        ? { accessible: false }
        : {
            accessible: true,
            accessibilityLabel: props.badge.accessibilityLabel,
            ...(props.badge.accessibilityHint === undefined
              ? {}
              : { accessibilityHint: props.badge.accessibilityHint }),
          })}
      className="flex-row items-center gap-1"
    >
      {props.pending ? (
        <AppActivityIndicator size="small" color={props.iconColor} style={{ width: 12 }} />
      ) : (
        <SymbolView name="arrow.uturn.forward" size={12} tintColor={props.iconColor} />
      )}
      <Text className="font-t3-medium text-xs text-foreground-secondary">{props.badge.label}</Text>
      {props.interactive ? (
        <SymbolView name="chevron.down" size={10} tintColor={props.iconColor} />
      ) : null}
    </View>
  );
}

/** Mounted only for unread steers, so other messages never subscribe to the thread projection. */
export function UnreadSteerInterruptAction(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
  readonly intent: OrchestrationV2UserMessageInputIntent | undefined;
  readonly iconColor: ColorValue;
}) {
  const gt = useGT();
  const m = useMessages();
  const restartSteer = useAtomCommand(threadEnvironment.restartSteerMessage, {
    reportFailure: false,
  });
  const [pending, setPending] = useState(false);
  const interruptible = useAtomValue(
    environmentThreadDetails.threadAtom({
      environmentId: props.environmentId,
      threadId: props.threadId,
    }),
    (thread) => unreadSteerInterruptible(thread?.projection, props.messageId),
  );
  const canOperateThread = useEnvironmentScope(props.environmentId, AuthOrchestrationOperateScope);
  const supported =
    useEnvironmentServerConfig(props.environmentId)?.environment.capabilities
      .steerMessageRestart === true;

  const available = interruptible && canOperateThread && supported;
  const badge = resolveUserMessageIntentBadge(props.intent, true, available, m);
  if (badge === null) return null;
  if (pending) {
    return <IntentBadgeView badge={badge} iconColor={props.iconColor} pending />;
  }

  if (!available) return <IntentBadgeView badge={badge} iconColor={props.iconColor} />;

  const interrupt = () => {
    setPending(true);
    void restartSteer({
      environmentId: props.environmentId,
      input: { threadId: props.threadId, messageId: props.messageId },
    }).then((result) => {
      setPending(false);
      if (result._tag !== "Failure") return;
      Dialog.alert(
        gt`Couldn't deliver this steer`,
        errorDisplayMessage(squashAtomCommandFailure(result), m) ??
          gt`The agent could not be interrupted.`,
      );
    });
  };

  return (
    <Menu
      actions={[{ id: INTERRUPT_ACTION_ID, title: m(msg("Interrupt & deliver")) }]}
      onPressAction={({ nativeEvent }) => {
        if (nativeEvent.event === INTERRUPT_ACTION_ID) interrupt();
      }}
    >
      <Pressable
        accessible
        accessibilityRole="button"
        accessibilityLabel={badge.accessibilityLabel}
        {...(badge.accessibilityHint === undefined
          ? {}
          : { accessibilityHint: badge.accessibilityHint })}
      >
        <IntentBadgeView badge={badge} iconColor={props.iconColor} interactive />
      </Pressable>
    </Menu>
  );
}
