/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { Dialog as DialogPrimitive } from "@base-ui/react/dialog";
import { Maximize2Icon, Minimize2Icon, XIcon, ZoomInIcon, ZoomOutIcon } from "lucide-react";
import {
  type CSSProperties,
  type KeyboardEvent as ReactKeyboardEvent,
  type MouseEvent as ReactMouseEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import { flushSync } from "react-dom";

import { Button } from "~/components/ui/button";
import { closeOpenPopups, hasOpenPopups } from "~/components/ui/open-popups";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { useStableCallback } from "~/hooks/useStableCallback";
import { isEditableFocused } from "~/lib/editableFocus";
import { observeResize } from "~/lib/observeResize";
import { cn } from "~/lib/utils";
import { useNativeTitlebarHeight } from "~/lib/windowControlsOverlay";
import {
  anchoredScroll,
  clampPointToSize,
  clampZoom,
  exceedsDragThreshold,
  fitScale,
  fitScroll,
  NODE_GRAPH_ZOOM_LIMITS,
  NODE_GRAPH_ZOOM_STEP,
  normalizeWheelDelta,
  panScroll,
  type Point,
  resolveViewportFrame,
  scaleOf,
  type Size,
  wheelZoomFactor,
  type ZoomLimits,
  type ZoomMode,
} from "./nodeGraphViewport";

export const NODE_GRAPH_NODE_ATTR = "data-node-graph-node";
export const NODE_GRAPH_NO_PAN_ATTR = "data-node-graph-no-pan";

export interface NodeGraphCanvasProps {
  readonly content: Size;
  readonly label: string;
  readonly resetKey?: string;
  readonly variant?: "fill" | "embedded";
  readonly allowFullscreen?: boolean;
  readonly fullscreenAside?: ReactNode;
  readonly fitAnchor?: Point;
  readonly limits?: ZoomLimits;
  readonly className?: string;
  readonly style?: CSSProperties;
  readonly children: ReactNode;
}

interface SafariGestureEvent extends Event {
  readonly scale: number;
  readonly clientX?: number;
  readonly clientY?: number;
}

interface DragState {
  readonly pointerId: number;
  readonly startPointer: Point;
  readonly startScroll: Point;
  active: boolean;
}

interface ClickSuppressionState {
  armed: boolean;
  pointerId: number | null;
  timerId: ReturnType<typeof setTimeout> | null;
}

const DEFAULT_FIT_ANCHOR: Point = { x: 0, y: 0.5 };
const ZERO_SIZE: Size = { width: 0, height: 0 };
const SCALE_EPSILON = 1e-6;
const VIEWPORT_SELECTOR = "[data-node-graph-viewport]";
const NO_PAN_SELECTOR = `[${NODE_GRAPH_NO_PAN_ATTR}]`;
const INTERACTIVE_OR_NODE_SELECTOR = `[${NODE_GRAPH_NODE_ATTR}], button, a, [role="button"], [role="link"], [tabindex]:not([data-node-graph-viewport])`;
const NON_NEUTRAL_FOCUS_SELECTOR =
  'button, a, [role="button"], [role="link"], [role="menuitem"], [role="checkbox"], [role="radio"], [role="switch"], [role="tab"], select, summary, [tabindex]:not([tabindex="-1"]):not([data-node-graph-viewport])';

function probePlatformScrollbar(doc: Document): Size {
  const host = doc.body ?? doc.documentElement;
  if (!host) return ZERO_SIZE;
  const probe = doc.createElement("div");
  probe.style.cssText =
    "position:fixed;top:-9999px;left:-9999px;width:100px;height:100px;overflow:scroll;visibility:hidden;pointer-events:none;";
  host.append(probe);
  const width = Math.max(0, probe.offsetWidth - probe.clientWidth);
  const height = Math.max(0, probe.offsetHeight - probe.clientHeight);
  probe.remove();
  return { width, height };
}

function getTargetElement(target: EventTarget | null): Element | null {
  if (target instanceof Element) return target;
  if (target instanceof Node) return target.parentElement;
  return null;
}

function isOnInteractiveOrNode(target: Element | null, viewport: HTMLDivElement): boolean {
  const match = target?.closest(INTERACTIVE_OR_NODE_SELECTOR) ?? null;
  return match !== null && match !== viewport && viewport.contains(match);
}

function isSpaceKey(key: string, code: string): boolean {
  return key === " " || code === "Space";
}

function trySetPointerCapture(element: HTMLElement, pointerId: number): void {
  try {
    element.setPointerCapture(pointerId);
  } catch {
    // Synthetic PointerEvents in tests have no active browser pointer to capture.
  }
}

function tryReleasePointerCapture(element: HTMLElement, pointerId: number): void {
  try {
    if (element.hasPointerCapture(pointerId)) {
      element.releasePointerCapture(pointerId);
    }
  } catch {
    // Ignore when capture was never acquired or was already released.
  }
}

function NodeGraphControls({
  scale,
  limits,
  isFit,
  isFullscreen,
  onZoomOut,
  onResetZoom,
  onZoomIn,
  onFit,
  onToggleFullscreen,
}: {
  readonly scale: number;
  readonly limits: ZoomLimits;
  readonly isFit: boolean;
  readonly isFullscreen: boolean;
  readonly onZoomOut: () => void;
  readonly onResetZoom: () => void;
  readonly onZoomIn: () => void;
  readonly onFit: () => void;
  readonly onToggleFullscreen: (() => void) | undefined;
}) {
  return (
    <div
      data-node-graph-no-pan
      className="flex shrink-0 items-center justify-end gap-0.5 border-t border-border/60 bg-background/80 px-2 py-1"
      role="group"
      aria-label="Zoom"
    >
      <SharedTooltipTrigger
        render={
          <Button
            size="icon-xs"
            variant="ghost"
            aria-label="Zoom out"
            disabled={scale <= limits.min + SCALE_EPSILON}
            onClick={onZoomOut}
          />
        }
        side="top"
        label="Zoom out (-)"
      >
        <ZoomOutIcon className="size-3.5" />
      </SharedTooltipTrigger>
      <button
        type="button"
        aria-label="Reset zoom to 100%"
        className="min-w-9 rounded px-1 text-center font-mono text-2xs text-muted-foreground tabular-nums hover:text-foreground"
        onClick={onResetZoom}
      >
        {Math.round(scale * 100)}%
      </button>
      <SharedTooltipTrigger
        render={
          <Button
            size="icon-xs"
            variant="ghost"
            aria-label="Zoom in"
            disabled={scale >= limits.max - SCALE_EPSILON}
            onClick={onZoomIn}
          />
        }
        side="top"
        label="Zoom in (+)"
      >
        <ZoomInIcon className="size-3.5" />
      </SharedTooltipTrigger>
      <SharedTooltipTrigger
        render={
          <Button
            size="xs"
            variant={isFit ? "secondary" : "ghost"}
            aria-pressed={isFit}
            aria-label="Fit to view"
            onClick={onFit}
          />
        }
        side="top"
        label="Fit to view (0)"
      >
        Fit
      </SharedTooltipTrigger>
      {onToggleFullscreen ? (
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost"
              aria-label={isFullscreen ? "Exit fullscreen" : "Fullscreen"}
              onClick={onToggleFullscreen}
            />
          }
          side="top"
          label={isFullscreen ? "Exit fullscreen (Esc)" : "Fullscreen"}
        >
          {isFullscreen ? (
            <Minimize2Icon className="size-3.5" />
          ) : (
            <Maximize2Icon className="size-3.5" />
          )}
        </SharedTooltipTrigger>
      ) : null}
    </div>
  );
}

export function NodeGraphCanvas({
  content,
  label,
  resetKey,
  variant = "fill",
  allowFullscreen = true,
  fullscreenAside,
  fitAnchor = DEFAULT_FIT_ANCHOR,
  limits = NODE_GRAPH_ZOOM_LIMITS,
  className,
  style,
  children,
}: NodeGraphCanvasProps) {
  const nativeTitlebarHeight = useNativeTitlebarHeight();
  const [fitViewport, setFitViewport] = useState<Size>(ZERO_SIZE);
  const [scrollbar, setScrollbar] = useState<Size | null>(null);
  const [prevResetKey, setPrevResetKey] = useState(resetKey);
  const [mode, setMode] = useState<ZoomMode>({ kind: "fit" });
  const [panning, setPanning] = useState(false);
  const [spaceHeld, setSpaceHeld] = useState(false);
  const [fullscreen, setFullscreen] = useState(false);

  if (prevResetKey !== resetKey) {
    setPrevResetKey(resetKey);
    setMode({ kind: "fit" });
    if (panning) setPanning(false);
    if (fullscreen) setFullscreen(false);
  }

  const isFullscreen = allowFullscreen && fullscreen;
  const [prevIsFullscreen, setPrevIsFullscreen] = useState(isFullscreen);
  if (prevIsFullscreen !== isFullscreen) {
    setPrevIsFullscreen(isFullscreen);
    setFitViewport(ZERO_SIZE);
    setMode({ kind: "fit" });
    if (panning) setPanning(false);
    if (spaceHeld) setSpaceHeld(false);
  }

  const effectiveVariant = isFullscreen ? "fill" : variant;

  const effectiveScrollbar = scrollbar ?? ZERO_SIZE;
  const scale = scaleOf(mode, content, fitViewport, limits);
  const frame = resolveViewportFrame({
    content,
    fitViewport,
    scale,
    scrollbar: effectiveScrollbar,
  });

  const outerRef = useRef<HTMLDivElement | null>(null);
  const viewportRef = useRef<HTMLDivElement | null>(null);
  const hoveredRef = useRef(false);
  const spaceHeldRef = useRef(false);
  const scrollbarMeasuredRef = useRef(false);
  const lastResetKeyRef = useRef(resetKey);
  const lastFullscreenRef = useRef(isFullscreen);
  const initialFitAppliedRef = useRef(false);
  const touchedRef = useRef(false);
  const pendingWheelRef = useRef<{
    rafId: number | null;
    factor: number;
    anchor: Point | null;
  }>({ rafId: null, factor: 1, anchor: null });
  const gestureRef = useRef<{ active: boolean; lastScale: number }>({
    active: false,
    lastScale: 1,
  });
  const dragRef = useRef<DragState | null>(null);
  const dragAbortRef = useRef<AbortController | null>(null);
  const clickSuppressionRef = useRef<ClickSuppressionState>({
    armed: false,
    pointerId: null,
    timerId: null,
  });

  const cancelPendingWheelZoom = useStableCallback(() => {
    const pending = pendingWheelRef.current;
    if (pending.rafId !== null) {
      cancelAnimationFrame(pending.rafId);
      pending.rafId = null;
    }
    pending.factor = 1;
    pending.anchor = null;
  });

  const clearClickSuppression = useStableCallback(() => {
    const suppression = clickSuppressionRef.current;
    if (suppression.timerId !== null) {
      clearTimeout(suppression.timerId);
    }
    suppression.armed = false;
    suppression.pointerId = null;
    suppression.timerId = null;
  });

  const armClickSuppression = (pointerId: number) => {
    const suppression = clickSuppressionRef.current;
    if (suppression.timerId !== null) {
      clearTimeout(suppression.timerId);
      suppression.timerId = null;
    }
    suppression.armed = true;
    suppression.pointerId = pointerId;
  };

  const scheduleClickSuppressionExpiry = () => {
    const suppression = clickSuppressionRef.current;
    if (!suppression.armed) return;
    if (suppression.timerId !== null) {
      clearTimeout(suppression.timerId);
    }
    suppression.timerId = setTimeout(() => {
      clearClickSuppression();
    }, 0);
  };

  const abortDrag = useStableCallback(() => {
    dragAbortRef.current?.abort();
    dragAbortRef.current = null;
    const activeDrag = dragRef.current;
    dragRef.current = null;
    const viewport = viewportRef.current;
    if (activeDrag !== null && activeDrag.active && viewport !== null) {
      tryReleasePointerCapture(viewport, activeDrag.pointerId);
    }
  });

  const zoomTo = (nextScale: number, anchor?: Point) => {
    cancelPendingWheelZoom();
    const clamped = clampZoom(nextScale, limits);
    if (Math.abs(clamped - scale) < SCALE_EPSILON) return;
    touchedRef.current = true;
    const viewport = viewportRef.current;
    if (viewport === null) {
      setMode({ kind: "manual", scale: clamped });
      return;
    }
    const beforeScroll: Point = { x: viewport.scrollLeft, y: viewport.scrollTop };
    const clampedAnchor = clampPointToSize(
      anchor ?? { x: frame.clientViewport.width / 2, y: frame.clientViewport.height / 2 },
      frame.clientViewport,
    );
    const nextFrame = resolveViewportFrame({
      content,
      fitViewport,
      scale: clamped,
      scrollbar: effectiveScrollbar,
    });
    flushSync(() => {
      setMode({ kind: "manual", scale: clamped });
    });
    const nextScroll = anchoredScroll({
      anchor: clampedAnchor,
      scroll: beforeScroll,
      before: { scale, offset: frame.offset },
      after: {
        scale: clamped,
        offset: nextFrame.offset,
        sizer: nextFrame.sizer,
        viewport: nextFrame.clientViewport,
      },
    });
    viewport.scrollLeft = nextScroll.x;
    viewport.scrollTop = nextScroll.y;
  };

  const fit = () => {
    cancelPendingWheelZoom();
    touchedRef.current = true;
    const targetScale = fitScale(content, fitViewport, limits);
    const fitFrame = resolveViewportFrame({
      content,
      fitViewport,
      scale: targetScale,
      scrollbar: effectiveScrollbar,
    });
    const viewport = viewportRef.current;
    if (viewport === null) {
      setMode({ kind: "fit" });
      return;
    }
    flushSync(() => {
      setMode({ kind: "fit" });
    });
    const nextScroll = fitScroll(fitFrame.sizer, fitFrame.clientViewport, fitAnchor);
    viewport.scrollLeft = nextScroll.x;
    viewport.scrollTop = nextScroll.y;
  };

  const flushWheelZoom = useStableCallback(() => {
    const pending = pendingWheelRef.current;
    const factor = pending.factor;
    const anchor = pending.anchor;
    pending.rafId = null;
    pending.factor = 1;
    pending.anchor = null;
    if (factor === 1 || anchor === null) return;
    zoomTo(scale * factor, anchor);
  });

  const onWheel = useStableCallback((event: WheelEvent) => {
    if (!event.ctrlKey && !event.metaKey) return;
    event.preventDefault();
    event.stopPropagation();
    if (gestureRef.current.active) return;
    const viewport = viewportRef.current;
    if (viewport === null) return;
    const deltaPx = normalizeWheelDelta(
      event.deltaY,
      event.deltaMode,
      viewport.clientHeight || 600,
    );
    if (deltaPx === 0) return;
    const rect = viewport.getBoundingClientRect();
    const pending = pendingWheelRef.current;
    pending.factor *= wheelZoomFactor(deltaPx);
    pending.anchor = clampPointToSize(
      { x: event.clientX - rect.left, y: event.clientY - rect.top },
      frame.clientViewport,
    );
    if (pending.rafId === null) {
      pending.rafId = requestAnimationFrame(flushWheelZoom);
    }
  });

  const onGestureStart = useStableCallback((raw: Event) => {
    const event = raw as SafariGestureEvent;
    event.preventDefault();
    event.stopPropagation();
    cancelPendingWheelZoom();
    const initialScale =
      typeof event.scale === "number" && Number.isFinite(event.scale) && event.scale > 0
        ? event.scale
        : 1;
    gestureRef.current = { active: true, lastScale: initialScale };
  });

  const onGestureChange = useStableCallback((raw: Event) => {
    const event = raw as SafariGestureEvent;
    event.preventDefault();
    event.stopPropagation();
    if (!gestureRef.current.active) return;
    const nextGestureScale = event.scale;
    if (
      typeof nextGestureScale !== "number" ||
      !Number.isFinite(nextGestureScale) ||
      nextGestureScale <= 0
    ) {
      return;
    }
    const ratio = nextGestureScale / gestureRef.current.lastScale;
    gestureRef.current.lastScale = nextGestureScale;
    const viewport = viewportRef.current;
    if (viewport === null) return;
    let anchor: Point = { x: frame.clientViewport.width / 2, y: frame.clientViewport.height / 2 };
    if (typeof event.clientX === "number" && typeof event.clientY === "number") {
      const rect = viewport.getBoundingClientRect();
      anchor = clampPointToSize(
        { x: event.clientX - rect.left, y: event.clientY - rect.top },
        frame.clientViewport,
      );
    }
    zoomTo(scale * ratio, anchor);
  });

  const onGestureEnd = useStableCallback((raw: Event) => {
    raw.preventDefault();
    raw.stopPropagation();
    gestureRef.current = { active: false, lastScale: 1 };
  });

  const onViewportResize = useStableCallback(() => {
    const node = viewportRef.current;
    if (node === null) return;
    const nextFit: Size = { width: node.offsetWidth, height: node.offsetHeight };
    setFitViewport((current) =>
      current.width === nextFit.width && current.height === nextFit.height ? current : nextFit,
    );
    if (nextFit.width > 0 && nextFit.height > 0) {
      const liveWidth =
        frame.needY && node.scrollHeight > node.clientHeight
          ? Math.max(0, node.offsetWidth - node.clientWidth)
          : null;
      const liveHeight =
        frame.needX && node.scrollWidth > node.clientWidth
          ? Math.max(0, node.offsetHeight - node.clientHeight)
          : null;
      if (liveWidth !== null || liveHeight !== null) {
        setScrollbar((current) => {
          const base = current ?? ZERO_SIZE;
          const width = liveWidth ?? base.width;
          const height = liveHeight ?? base.height;
          return current !== null && current.width === width && current.height === height
            ? current
            : { width, height };
        });
      }
    }
  });

  const onViewportClickCapture = useStableCallback((event: MouseEvent) => {
    const suppression = clickSuppressionRef.current;
    if (!suppression.armed) return;
    if (event.detail === 0) return;
    if (
      "pointerId" in event &&
      typeof event.pointerId === "number" &&
      event.pointerId >= 0 &&
      suppression.pointerId !== null &&
      event.pointerId !== suppression.pointerId
    ) {
      return;
    }
    event.preventDefault();
    event.stopPropagation();
    clearClickSuppression();
  });

  const attachOuter = useStableCallback((node: HTMLDivElement | null) => {
    outerRef.current = node;
    if (node === null) return undefined;
    node.addEventListener("wheel", onWheel, { passive: false });
    node.addEventListener("gesturestart", onGestureStart, { passive: false });
    node.addEventListener("gesturechange", onGestureChange, { passive: false });
    node.addEventListener("gestureend", onGestureEnd, { passive: false });
    return () => {
      node.removeEventListener("wheel", onWheel);
      node.removeEventListener("gesturestart", onGestureStart);
      node.removeEventListener("gesturechange", onGestureChange);
      node.removeEventListener("gestureend", onGestureEnd);
      cancelPendingWheelZoom();
      gestureRef.current = { active: false, lastScale: 1 };
      hoveredRef.current = false;
      if (outerRef.current === node) {
        outerRef.current = null;
      }
    };
  });

  const attachViewport = useStableCallback((node: HTMLDivElement | null) => {
    if (node === null) return undefined;
    viewportRef.current = node;
    if (!scrollbarMeasuredRef.current) {
      scrollbarMeasuredRef.current = true;
      setScrollbar(probePlatformScrollbar(node.ownerDocument));
    }
    const nextFit: Size = { width: node.offsetWidth, height: node.offsetHeight };
    setFitViewport((current) =>
      current.width === nextFit.width && current.height === nextFit.height ? current : nextFit,
    );
    const stopResize = observeResize(node, onViewportResize);
    node.addEventListener("click", onViewportClickCapture, true);
    return () => {
      stopResize();
      node.removeEventListener("click", onViewportClickCapture, true);
      if (viewportRef.current === node) {
        cancelPendingWheelZoom();
        abortDrag();
        clearClickSuppression();
        viewportRef.current = null;
      }
    };
  });

  const onWindowKeyDown = useStableCallback((event: KeyboardEvent) => {
    if (!isSpaceKey(event.key, event.code)) return;
    if (
      event.defaultPrevented ||
      event.isComposing ||
      event.ctrlKey ||
      event.metaKey ||
      event.altKey
    ) {
      return;
    }
    const viewport = viewportRef.current;
    if (viewport === null) return;
    const activeElement = document.activeElement;
    if (event.repeat) {
      if (spaceHeldRef.current) {
        event.preventDefault();
        if (activeElement === viewport) event.stopPropagation();
      }
      return;
    }
    if (activeElement === viewport) {
      spaceHeldRef.current = true;
      setSpaceHeld(true);
      event.preventDefault();
      event.stopPropagation();
      return;
    }
    if (!hoveredRef.current) return;
    const activeViewport = activeElement?.closest(VIEWPORT_SELECTOR) ?? null;
    if (activeViewport !== null && activeViewport !== viewport) return;
    if (isEditableFocused(activeElement)) return;
    if (activeElement !== null && activeElement.closest(NON_NEUTRAL_FOCUS_SELECTOR) !== null) {
      return;
    }
    spaceHeldRef.current = true;
    setSpaceHeld(true);
    event.preventDefault();
  });

  const onWindowKeyUp = useStableCallback((event: KeyboardEvent) => {
    if (!isSpaceKey(event.key, event.code)) return;
    if (!spaceHeldRef.current) return;
    spaceHeldRef.current = false;
    setSpaceHeld(false);
  });

  const onWindowBlur = useStableCallback(() => {
    if (!spaceHeldRef.current) return;
    spaceHeldRef.current = false;
    setSpaceHeld(false);
  });

  const setFullscreenMode = useStableCallback((next: boolean) => {
    cancelPendingWheelZoom();
    gestureRef.current = { active: false, lastScale: 1 };
    abortDrag();
    clearClickSuppression();
    hoveredRef.current = false;
    spaceHeldRef.current = false;
    touchedRef.current = false;
    initialFitAppliedRef.current = false;
    setPanning(false);
    setSpaceHeld(false);
    setFitViewport(ZERO_SIZE);
    setMode({ kind: "fit" });
    setFullscreen(next);
  });

  const onFullscreenKeyDown = useStableCallback((event: KeyboardEvent) => {
    if (event.key !== "Escape") return;
    if (event.defaultPrevented || event.isComposing) return;
    event.preventDefault();
    event.stopPropagation();
    event.stopImmediatePropagation();
    if (hasOpenPopups()) {
      closeOpenPopups();
      return;
    }
    setFullscreenMode(false);
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- intercepts Escape in capture phase while fullscreen overlay is active
  useEffect(() => {
    if (!isFullscreen) return undefined;
    window.addEventListener("keydown", onFullscreenKeyDown, true);
    return () => {
      window.removeEventListener("keydown", onFullscreenKeyDown, true);
    };
  }, [isFullscreen, onFullscreenKeyDown]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes window keydown/keyup/blur listeners for Space-pan while mounted
  useEffect(() => {
    window.addEventListener("keydown", onWindowKeyDown);
    window.addEventListener("keyup", onWindowKeyUp);
    window.addEventListener("blur", onWindowBlur);
    return () => {
      window.removeEventListener("keydown", onWindowKeyDown);
      window.removeEventListener("keyup", onWindowKeyUp);
      window.removeEventListener("blur", onWindowBlur);
      spaceHeldRef.current = false;
    };
  }, [onWindowKeyDown, onWindowKeyUp, onWindowBlur]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- syncs native DOM scrollLeft/scrollTop and cancels pending rAF/drag on resetKey/fullscreen change or initial fit
  useLayoutEffect(() => {
    const viewport = viewportRef.current;
    const resetChanged = lastResetKeyRef.current !== resetKey;
    const fullscreenChanged = lastFullscreenRef.current !== isFullscreen;
    if (resetChanged || fullscreenChanged) {
      lastResetKeyRef.current = resetKey;
      lastFullscreenRef.current = isFullscreen;
      cancelPendingWheelZoom();
      gestureRef.current = { active: false, lastScale: 1 };
      abortDrag();
      clearClickSuppression();
      touchedRef.current = false;
      initialFitAppliedRef.current = false;
    }
    if (viewport === null) return;
    const hasMeasure =
      fitViewport.width > 0 && fitViewport.height > 0 && content.width > 0 && content.height > 0;
    if (!hasMeasure) {
      if (resetChanged || fullscreenChanged) {
        viewport.scrollLeft = 0;
        viewport.scrollTop = 0;
      }
      return;
    }
    if (
      resetChanged ||
      fullscreenChanged ||
      (!initialFitAppliedRef.current && !touchedRef.current && mode.kind === "fit")
    ) {
      const nextScroll = fitScroll(frame.sizer, frame.clientViewport, fitAnchor);
      viewport.scrollLeft = nextScroll.x;
      viewport.scrollTop = nextScroll.y;
      initialFitAppliedRef.current = true;
    }
  }, [
    resetKey,
    isFullscreen,
    content.width,
    content.height,
    fitViewport.width,
    fitViewport.height,
    frame.sizer,
    frame.clientViewport,
    fitAnchor,
    mode.kind,
    cancelPendingWheelZoom,
    abortDrag,
    clearClickSuppression,
  ]);

  const onPointerDown = (event: ReactPointerEvent<HTMLDivElement>) => {
    clearClickSuppression();
    if (event.pointerType === "touch") return;
    if (event.button !== 0 && event.button !== 1) return;
    const viewport = viewportRef.current;
    if (viewport === null) return;
    const target = getTargetElement(event.target);
    if (
      target !== null &&
      (isEditableFocused(target) || target.closest(NO_PAN_SELECTOR) !== null)
    ) {
      return;
    }
    if (dragRef.current !== null && dragRef.current.pointerId !== event.pointerId) return;
    abortDrag();

    const onInteractiveOrNode = isOnInteractiveOrNode(target, viewport);
    const immediate =
      event.button === 1 || spaceHeldRef.current || (event.button === 0 && !onInteractiveOrNode);

    const controller = new AbortController();
    dragAbortRef.current = controller;
    const signal = controller.signal;
    const drag: DragState = {
      pointerId: event.pointerId,
      startPointer: { x: event.clientX, y: event.clientY },
      startScroll: { x: viewport.scrollLeft, y: viewport.scrollTop },
      active: immediate,
    };
    dragRef.current = drag;

    if (immediate) {
      event.preventDefault();
      viewport.focus({ preventScroll: true });
      trySetPointerCapture(viewport, event.pointerId);
      touchedRef.current = true;
      setPanning(true);
      if (event.button === 0 && spaceHeldRef.current && onInteractiveOrNode) {
        armClickSuppression(event.pointerId);
      }
    }

    const handlePointerMove = (moveEvent: PointerEvent) => {
      if (moveEvent.pointerId !== drag.pointerId) return;
      const currentViewport = viewportRef.current;
      if (currentViewport === null) return;
      const currentPointer: Point = { x: moveEvent.clientX, y: moveEvent.clientY };
      if (!drag.active) {
        if (!exceedsDragThreshold(drag.startPointer, currentPointer)) return;
        drag.active = true;
        touchedRef.current = true;
        trySetPointerCapture(currentViewport, moveEvent.pointerId);
        setPanning(true);
        window.getSelection()?.removeAllRanges();
        armClickSuppression(moveEvent.pointerId);
      }
      const nextScroll = panScroll(drag.startScroll, drag.startPointer, currentPointer);
      currentViewport.scrollLeft = nextScroll.x;
      currentViewport.scrollTop = nextScroll.y;
    };

    const handlePointerUp = (upEvent: PointerEvent) => {
      if (upEvent.pointerId !== drag.pointerId) return;
      const wasActive = drag.active;
      abortDrag();
      if (wasActive) setPanning(false);
      if (clickSuppressionRef.current.armed) {
        scheduleClickSuppressionExpiry();
      }
    };

    const handleCancelOrBlur = (cancelEvent?: Event) => {
      if (
        cancelEvent !== undefined &&
        "pointerId" in cancelEvent &&
        typeof cancelEvent.pointerId === "number" &&
        cancelEvent.pointerId !== drag.pointerId
      ) {
        return;
      }
      const wasActive = drag.active;
      abortDrag();
      clearClickSuppression();
      if (wasActive) setPanning(false);
    };

    window.addEventListener("pointermove", handlePointerMove, { signal });
    window.addEventListener("pointerup", handlePointerUp, { signal });
    window.addEventListener("pointercancel", handleCancelOrBlur, { signal });
    window.addEventListener("lostpointercapture", handleCancelOrBlur, { signal });
    window.addEventListener("blur", () => handleCancelOrBlur(), { signal });
  };

  const onAuxClick = (event: ReactMouseEvent<HTMLDivElement>) => {
    if (event.button === 1) event.preventDefault();
  };

  const onDoubleClick = (event: ReactMouseEvent<HTMLDivElement>) => {
    const viewport = viewportRef.current;
    if (viewport === null) return;
    const target = getTargetElement(event.target);
    if (
      target !== null &&
      (isEditableFocused(target) || target.closest(NO_PAN_SELECTOR) !== null)
    ) {
      return;
    }
    if (isOnInteractiveOrNode(target, viewport)) return;
    fit();
  };

  const onKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>) => {
    if (
      event.defaultPrevented ||
      event.nativeEvent.isComposing ||
      event.ctrlKey ||
      event.metaKey ||
      event.altKey
    ) {
      return;
    }
    const viewport = viewportRef.current;
    if (viewport === null || event.target !== viewport) return;

    if (isSpaceKey(event.key, event.code)) {
      event.preventDefault();
      event.stopPropagation();
      if (!event.repeat && !spaceHeldRef.current) {
        spaceHeldRef.current = true;
        setSpaceHeld(true);
      }
      return;
    }

    const viewportCenter: Point = {
      x: frame.clientViewport.width / 2,
      y: frame.clientViewport.height / 2,
    };
    if (event.key === "+" || event.key === "=") {
      event.preventDefault();
      event.stopPropagation();
      zoomTo(scale * NODE_GRAPH_ZOOM_STEP, viewportCenter);
    } else if (event.key === "-" || event.key === "_") {
      event.preventDefault();
      event.stopPropagation();
      zoomTo(scale / NODE_GRAPH_ZOOM_STEP, viewportCenter);
    } else if (event.key === "0") {
      event.preventDefault();
      event.stopPropagation();
      fit();
    } else if (event.key === "1") {
      event.preventDefault();
      event.stopPropagation();
      zoomTo(1, viewportCenter);
    }
  };

  const canvas = (
    <div
      ref={attachOuter}
      data-node-graph
      onPointerEnter={() => {
        hoveredRef.current = true;
      }}
      onPointerLeave={() => {
        hoveredRef.current = false;
      }}
      className={cn(
        "relative flex min-h-0 min-w-0 flex-col",
        effectiveVariant === "fill" && "flex-1",
        !isFullscreen && className,
      )}
      style={isFullscreen ? undefined : style}
    >
      <div
        ref={attachViewport}
        role="region"
        aria-label={label}
        aria-roledescription="canvas"
        aria-keyshortcuts="+ = - _ 0 1 Space"
        tabIndex={0}
        data-node-graph-viewport
        data-panning={panning ? "" : undefined}
        data-space-pan={spaceHeld ? "" : undefined}
        style={{
          overflowX: frame.needX ? "auto" : "hidden",
          overflowY: frame.needY ? "auto" : "hidden",
        }}
        className={cn(
          "size-full min-h-0 min-w-0 flex-1 select-none bg-muted/20 cursor-grab [touch-action:pan-x_pan-y]",
          "outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
          "data-[panning]:cursor-grabbing data-[panning]:**:cursor-grabbing data-[space-pan]:**:cursor-grab",
          effectiveVariant === "fill" ? "overscroll-contain" : "overscroll-x-contain",
        )}
        onPointerDown={onPointerDown}
        onAuxClick={onAuxClick}
        onDoubleClick={onDoubleClick}
        onKeyDown={onKeyDown}
        onDragStart={(event) => event.preventDefault()}
      >
        <div
          className="relative overflow-clip"
          style={{ width: frame.sizer.width, height: frame.sizer.height }}
        >
          <div
            className="absolute top-0 left-0 origin-top-left [contain:layout_paint]"
            style={{
              width: content.width,
              height: content.height,
              transform: `translate(${frame.offset.x}px, ${frame.offset.y}px) scale(${scale})`,
            }}
          >
            {children}
          </div>
        </div>
      </div>

      <NodeGraphControls
        scale={scale}
        limits={limits}
        isFit={mode.kind === "fit"}
        isFullscreen={isFullscreen}
        onZoomOut={() => zoomTo(scale / NODE_GRAPH_ZOOM_STEP)}
        onResetZoom={() => zoomTo(1)}
        onZoomIn={() => zoomTo(scale * NODE_GRAPH_ZOOM_STEP)}
        onFit={fit}
        onToggleFullscreen={allowFullscreen ? () => setFullscreenMode(!isFullscreen) : undefined}
      />
    </div>
  );

  return (
    <>
      {isFullscreen ? null : canvas}
      {allowFullscreen ? (
        <DialogPrimitive.Root
          open={isFullscreen}
          modal
          onOpenChange={(nextOpen) => {
            if (!nextOpen) setFullscreenMode(false);
          }}
        >
          <DialogPrimitive.Portal>
            <DialogPrimitive.Viewport className="fixed inset-0 z-50 flex flex-col [-webkit-app-region:no-drag]">
              <DialogPrimitive.Popup
                aria-label={`${label} fullscreen`}
                initialFocus={() => viewportRef.current ?? true}
                finalFocus={() =>
                  outerRef.current?.querySelector<HTMLButtonElement>(
                    'button[aria-label="Fullscreen"]',
                  ) ?? false
                }
                className="flex size-full min-h-0 flex-col bg-background outline-none [-webkit-app-region:no-drag]"
                style={nativeTitlebarHeight > 0 ? { paddingTop: nativeTitlebarHeight } : undefined}
              >
                <div
                  data-node-graph-fullscreen-header
                  data-node-graph-no-pan
                  className="flex h-[var(--workspace-topbar-height)] min-h-[var(--workspace-topbar-height)] shrink-0 items-center justify-between gap-2 border-b border-border/60 bg-background/95 pl-(--workspace-gutter-start) pr-(--workspace-gutter-end) wco:pr-(--workspace-native-controls-inset) [-webkit-app-region:no-drag]"
                >
                  <span className="truncate text-xs font-medium text-foreground">{label}</span>
                  <Button
                    size="xs"
                    variant="ghost"
                    aria-label="Close fullscreen"
                    onClick={() => setFullscreenMode(false)}
                  >
                    <XIcon className="size-3.5" />
                    Close
                  </Button>
                </div>
                <div className="flex min-h-0 flex-1 overflow-hidden">
                  {isFullscreen ? canvas : null}
                  {fullscreenAside ? (
                    <aside
                      data-node-graph-fullscreen-aside
                      data-node-graph-no-pan
                      className="min-h-0 shrink-0 overflow-y-auto border-l border-border/70 bg-background"
                    >
                      {fullscreenAside}
                    </aside>
                  ) : null}
                </div>
              </DialogPrimitive.Popup>
            </DialogPrimitive.Viewport>
          </DialogPrimitive.Portal>
        </DialogPrimitive.Root>
      ) : null}
    </>
  );
}
