import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { cn } from "~/lib/utils";
import { progressView } from "./nodeProgress.logic";
import type { TreeProgress } from "./wire";

export function NodeProgress({ progress }: { readonly progress: TreeProgress | null | undefined }) {
  const view = progressView(progress);
  if (view === null) return null;

  const content = (
    <>
      <div
        role="progressbar"
        aria-valuemin={0}
        aria-valuemax={view.total}
        aria-valuenow={view.done}
        aria-label={view.ariaLabel}
        className="h-1 min-w-0 flex-1 overflow-hidden rounded-full bg-muted"
      >
        <div
          className={cn(
            "h-full w-full origin-left rounded-full transition-transform duration-300 motion-reduce:transition-none",
            view.complete ? "bg-success" : "bg-primary/60",
          )}
          style={{ transform: `scaleX(${view.percent / 100})` }}
        />
      </div>
      <span className="shrink-0 font-mono text-3xs text-muted-foreground tabular-nums">
        {view.label}
      </span>
    </>
  );

  if (view.breakdown === null) {
    return (
      <div data-umcode-tree-progress className="flex h-3.5 items-center gap-1.5">
        {content}
      </div>
    );
  }

  return (
    <SharedTooltipTrigger
      render={
        <div
          tabIndex={0}
          aria-label={view.breakdown}
          data-umcode-tree-progress
          className="flex h-3.5 items-center gap-1.5 rounded-sm outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        />
      }
      side="bottom"
      label={view.breakdown}
    >
      {content}
    </SharedTooltipTrigger>
  );
}
