export interface Size {
  readonly width: number;
  readonly height: number;
}

export interface Point {
  readonly x: number;
  readonly y: number;
}

export interface ZoomLimits {
  readonly min: number;
  readonly max: number;
}

export const NODE_GRAPH_ZOOM_LIMITS: ZoomLimits = { min: 0.25, max: 2 };
export const NODE_GRAPH_ZOOM_STEP = 1.2;
export const NODE_GRAPH_DRAG_THRESHOLD_PX = 4;

export type ZoomMode =
  | { readonly kind: "fit" }
  | { readonly kind: "manual"; readonly scale: number };

export interface ViewportFrame {
  readonly needX: boolean;
  readonly needY: boolean;
  readonly clientViewport: Size;
  readonly sizer: Size;
  readonly offset: Point;
}

const FRAME_EPSILON_PX = 0.5;
const DOM_DELTA_LINE = 1;
const DOM_DELTA_PAGE = 2;
const WHEEL_LINE_PX = 16;
const WHEEL_DELTA_CLAMP_PX = 100;
const WHEEL_ZOOM_SENSITIVITY = 0.002;

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

export function clampZoom(scale: number, limits: ZoomLimits = NODE_GRAPH_ZOOM_LIMITS): number {
  if (Number.isNaN(scale)) return clamp(1, limits.min, limits.max);
  return clamp(scale, limits.min, limits.max);
}

export function fitScale(
  content: Size,
  viewport: Size,
  limits: ZoomLimits = NODE_GRAPH_ZOOM_LIMITS,
): number {
  if (content.width <= 0 || content.height <= 0 || viewport.width <= 0 || viewport.height <= 0) {
    return 1;
  }
  const raw = Math.min(1, viewport.width / content.width, viewport.height / content.height);
  return clamp(raw, limits.min, Math.min(1, limits.max));
}

export function scaleOf(
  mode: ZoomMode,
  content: Size,
  viewport: Size,
  limits: ZoomLimits = NODE_GRAPH_ZOOM_LIMITS,
): number {
  return mode.kind === "fit" ? fitScale(content, viewport, limits) : clampZoom(mode.scale, limits);
}

export function resolveViewportFrame(input: {
  readonly content: Size;
  readonly fitViewport: Size;
  readonly scale: number;
  readonly scrollbar: Size;
}): ViewportFrame {
  const scaledWidth = Math.max(0, input.content.width) * input.scale;
  const scaledHeight = Math.max(0, input.content.height) * input.scale;
  const viewportWidth = Math.max(0, input.fitViewport.width);
  const viewportHeight = Math.max(0, input.fitViewport.height);
  const scrollbarWidth = Math.max(0, input.scrollbar.width);
  const scrollbarHeight = Math.max(0, input.scrollbar.height);

  let needX = scaledWidth > viewportWidth + FRAME_EPSILON_PX;
  let needY = scaledHeight > viewportHeight + FRAME_EPSILON_PX;

  if (
    needX &&
    !needY &&
    scaledHeight > Math.max(0, viewportHeight - scrollbarHeight) + FRAME_EPSILON_PX
  ) {
    needY = true;
  }
  if (
    needY &&
    !needX &&
    scaledWidth > Math.max(0, viewportWidth - scrollbarWidth) + FRAME_EPSILON_PX
  ) {
    needX = true;
  }

  const clientViewport: Size = {
    width: Math.max(0, viewportWidth - (needY ? scrollbarWidth : 0)),
    height: Math.max(0, viewportHeight - (needX ? scrollbarHeight : 0)),
  };
  const sizer: Size = {
    width: Math.max(scaledWidth, clientViewport.width),
    height: Math.max(scaledHeight, clientViewport.height),
  };
  const offset: Point = {
    x: Math.max(0, (clientViewport.width - scaledWidth) / 2),
    y: Math.max(0, (clientViewport.height - scaledHeight) / 2),
  };

  return { needX, needY, clientViewport, sizer, offset };
}

export function screenToWorld(screen: Point, scroll: Point, offset: Point, scale: number): Point {
  return {
    x: (screen.x + scroll.x - offset.x) / scale,
    y: (screen.y + scroll.y - offset.y) / scale,
  };
}

export function worldToScreen(world: Point, scroll: Point, offset: Point, scale: number): Point {
  return {
    x: offset.x + world.x * scale - scroll.x,
    y: offset.y + world.y * scale - scroll.y,
  };
}

export function clampPointToSize(point: Point, size: Size): Point {
  return {
    x: clamp(point.x, 0, Math.max(0, size.width)),
    y: clamp(point.y, 0, Math.max(0, size.height)),
  };
}

export function anchoredScroll(input: {
  readonly anchor: Point;
  readonly scroll: Point;
  readonly before: { readonly scale: number; readonly offset: Point };
  readonly after: {
    readonly scale: number;
    readonly offset: Point;
    readonly sizer?: Size;
    readonly viewport?: Size;
  };
}): Point {
  if (input.before.scale <= 0) return { x: 0, y: 0 };
  const world = screenToWorld(input.anchor, input.scroll, input.before.offset, input.before.scale);
  const rawX = input.after.offset.x + world.x * input.after.scale - input.anchor.x;
  const rawY = input.after.offset.y + world.y * input.after.scale - input.anchor.y;
  const maxX =
    input.after.sizer !== undefined && input.after.viewport !== undefined
      ? Math.max(0, input.after.sizer.width - input.after.viewport.width)
      : Number.POSITIVE_INFINITY;
  const maxY =
    input.after.sizer !== undefined && input.after.viewport !== undefined
      ? Math.max(0, input.after.sizer.height - input.after.viewport.height)
      : Number.POSITIVE_INFINITY;
  return {
    x: clamp(rawX, 0, maxX),
    y: clamp(rawY, 0, maxY),
  };
}

export function fitScroll(sizer: Size, viewport: Size, anchor: Point): Point {
  return {
    x: Math.max(0, sizer.width - viewport.width) * clamp(anchor.x, 0, 1),
    y: Math.max(0, sizer.height - viewport.height) * clamp(anchor.y, 0, 1),
  };
}

export function normalizeWheelDelta(delta: number, deltaMode: number, pageSize: number): number {
  if (deltaMode === DOM_DELTA_LINE) return delta * WHEEL_LINE_PX;
  if (deltaMode === DOM_DELTA_PAGE) return delta * pageSize;
  return delta;
}

export function wheelZoomFactor(deltaPx: number): number {
  return Math.exp(
    -clamp(deltaPx, -WHEEL_DELTA_CLAMP_PX, WHEEL_DELTA_CLAMP_PX) * WHEEL_ZOOM_SENSITIVITY,
  );
}

export function exceedsDragThreshold(
  start: Point,
  current: Point,
  threshold: number = NODE_GRAPH_DRAG_THRESHOLD_PX,
): boolean {
  return Math.hypot(current.x - start.x, current.y - start.y) >= threshold;
}

export function panScroll(startScroll: Point, startPointer: Point, pointer: Point): Point {
  return {
    x: startScroll.x - (pointer.x - startPointer.x),
    y: startScroll.y - (pointer.y - startPointer.y),
  };
}
