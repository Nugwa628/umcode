/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { ScopedThreadRef } from "@t3tools/contracts";

import ChatView from "~/components/ChatView";
import { BackgroundThreadContext } from "~/components/chat/backgroundThread";
import { useOpenThreadFamily } from "~/components/ThreadRouteView";
import { ComposerHandleContext } from "~/composerHandleContext";
import type { ToolCallDiffTarget } from "~/diffPanelStore";
import type { SideChatParentPanel } from "~/lib/sideChatPane";
import { useQuietThreadShell } from "~/state/entities";
import { useEnvironmentShellHasSnapshot } from "~/state/shell";
import { PanePreview } from "./PanePreview";

export function EmbeddedPaneChat({
  threadRef,
  hostRef,
  background = true,
  preview = false,
  onOpenToolDiff,
  onRunShellCommand,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly hostRef: ScopedThreadRef;
  readonly background?: boolean;
  readonly preview?: boolean;
  readonly onOpenToolDiff: (target: ToolCallDiffTarget, threadRef: ScopedThreadRef) => void;
  readonly onRunShellCommand: (command: string, threadRef: ScopedThreadRef) => void;
}) {
  const shell = useQuietThreadShell(threadRef);
  const snapshotLoaded = useEnvironmentShellHasSnapshot(threadRef.environmentId);
  useOpenThreadFamily(threadRef, snapshotLoaded && shell === null);

  const panel: SideChatParentPanel = {
    hostRef,
    openToolDiff: (target) => onOpenToolDiff(target, threadRef),
    runShellCommand: (command) => onRunShellCommand(command, threadRef),
  };

  if (shell === null) {
    return (
      <div className="flex flex-1 items-center justify-center p-4 text-xs text-muted-foreground">
        {snapshotLoaded ? "This thread is no longer available." : "Loading thread…"}
      </div>
    );
  }

  if (preview) return <PanePreview threadRef={threadRef} />;

  return (
    <div data-side-chat-pane className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <BackgroundThreadContext value={background}>
        <ComposerHandleContext value={null}>
          <ChatView
            key={threadRef.threadId}
            environmentId={threadRef.environmentId}
            threadId={threadRef.threadId}
            routeKind="server"
            embedded={panel}
          />
        </ComposerHandleContext>
      </BackgroundThreadContext>
    </div>
  );
}
