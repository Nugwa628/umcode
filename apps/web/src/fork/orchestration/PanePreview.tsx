/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { ScopedThreadRef } from "@t3tools/contracts";

import { ReadOnlyThreadTimeline } from "~/components/chat/ReadOnlyThreadTimeline";
import type { TurnItemSource } from "~/components/chat/timelineRowContext";
import { useThreadProjection } from "~/state/entities";
import { orchestrationEnvironment } from "~/state/orchestration";

const NO_ATTACHMENT_URLS: ReadonlyMap<string, string> = new Map();
const noAttachmentUrls = () => NO_ATTACHMENT_URLS;
const ignore = () => {};
const renderNothing = () => null;

/** An unfocused deck pane: the thread's timeline as it streams, with no composer. Focusing the pane swaps in the full chat. */
export function PanePreview({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const projection = useThreadProjection(threadRef)?.projection ?? null;
  const { environmentId } = threadRef;
  // The timeline keys rows to no environment, so an expanded row reads its detail through this one.
  const turnItemSource: TurnItemSource = {
    detail: (input) => orchestrationEnvironment.turnItem({ environmentId, input }),
  };

  if (projection === null) {
    return (
      <div className="flex flex-1 items-center justify-center p-4 text-xs text-muted-foreground">
        Loading thread…
      </div>
    );
  }

  return (
    <div
      data-umcode-pane-preview={threadRef.threadId}
      data-chat-canvas
      className="flex min-h-0 flex-1 flex-col overflow-hidden [--chat-lane-inset-end:0px] [--chat-lane-inset-start:0px] [--chat-timeline-gutter:0px]"
    >
      <ReadOnlyThreadTimeline
        // No ":" so the timeline finds no environment thread behind the key.
        threadKey={`pane-preview-${threadRef.threadId}`}
        projection={projection}
        historyControls={undefined}
        turnItemSource={turnItemSource}
        attachmentUrls={noAttachmentUrls}
        onImageExpand={ignore}
        onFileOpen={ignore}
        renderHtmlRender={renderNothing}
      >
        {renderNothing}
      </ReadOnlyThreadTimeline>
    </div>
  );
}
