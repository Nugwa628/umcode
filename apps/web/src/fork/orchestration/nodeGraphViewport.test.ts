import { describe, expect, it } from "vite-plus/test";

import {
  anchoredScroll,
  clampPointToSize,
  clampZoom,
  exceedsDragThreshold,
  fitScale,
  fitScroll,
  NODE_GRAPH_DRAG_THRESHOLD_PX,
  NODE_GRAPH_ZOOM_LIMITS,
  normalizeWheelDelta,
  panScroll,
  resolveViewportFrame,
  scaleOf,
  screenToWorld,
  wheelZoomFactor,
  worldToScreen,
} from "./nodeGraphViewport";

describe("nodeGraphViewport", () => {
  describe("clampZoom, fitScale, and scaleOf", () => {
    it("clamps zoom scales to limits", () => {
      expect(clampZoom(0.1)).toBe(NODE_GRAPH_ZOOM_LIMITS.min);
      expect(clampZoom(3.5)).toBe(NODE_GRAPH_ZOOM_LIMITS.max);
      expect(clampZoom(1.25)).toBe(1.25);
      expect(clampZoom(Number.NaN)).toBe(1);
    });

    it("computes fitScale for width, height, 100% cap, min clamp, and zero sizes", () => {
      expect(fitScale({ width: 1600, height: 400 }, { width: 800, height: 600 })).toBe(0.5);
      expect(fitScale({ width: 400, height: 1200 }, { width: 800, height: 600 })).toBe(0.5);
      expect(fitScale({ width: 300, height: 200 }, { width: 800, height: 600 })).toBe(1);
      expect(fitScale({ width: 4000, height: 800 }, { width: 800, height: 400 })).toBe(0.25);
      expect(fitScale({ width: 0, height: 400 }, { width: 800, height: 400 })).toBe(1);
      expect(fitScale({ width: 400, height: 0 }, { width: 800, height: 400 })).toBe(1);
      expect(fitScale({ width: 400, height: 400 }, { width: 0, height: 400 })).toBe(1);
      expect(fitScale({ width: 400, height: 400 }, { width: 800, height: 0 })).toBe(1);
      expect(
        fitScale({ width: 300, height: 200 }, { width: 800, height: 600 }, { min: 0.2, max: 0.8 }),
      ).toBe(0.8);
    });

    it("resolves scaleOf for fit and manual zoom modes", () => {
      expect(
        scaleOf({ kind: "fit" }, { width: 1600, height: 400 }, { width: 800, height: 400 }),
      ).toBe(0.5);
      expect(
        scaleOf(
          { kind: "manual", scale: 5 },
          { width: 1600, height: 400 },
          { width: 800, height: 400 },
        ),
      ).toBe(NODE_GRAPH_ZOOM_LIMITS.max);
    });
  });

  describe("resolveViewportFrame and fitScroll", () => {
    const classic = { width: 15, height: 15 };

    it("keeps an exact-fit graph scrollbar-free even with classic scrollbars", () => {
      const frame = resolveViewportFrame({
        content: { width: 800, height: 400 },
        fitViewport: { width: 800, height: 400 },
        scale: 1,
        scrollbar: classic,
      });
      expect(frame).toEqual({
        needX: false,
        needY: false,
        clientViewport: { width: 800, height: 400 },
        sizer: { width: 800, height: 400 },
        offset: { x: 0, y: 0 },
      });
    });

    it("induces the perpendicular scrollbar on pass 2 when the first scrollbar shrinks the axis", () => {
      const inducedY = resolveViewportFrame({
        content: { width: 1000, height: 395 },
        fitViewport: { width: 800, height: 400 },
        scale: 1,
        scrollbar: classic,
      });
      expect(inducedY).toEqual({
        needX: true,
        needY: true,
        clientViewport: { width: 785, height: 385 },
        sizer: { width: 1000, height: 395 },
        offset: { x: 0, y: 0 },
      });

      const inducedX = resolveViewportFrame({
        content: { width: 795, height: 600 },
        fitViewport: { width: 800, height: 400 },
        scale: 1,
        scrollbar: classic,
      });
      expect(inducedX).toEqual({
        needX: true,
        needY: true,
        clientViewport: { width: 785, height: 385 },
        sizer: { width: 795, height: 600 },
        offset: { x: 0, y: 0 },
      });
    });

    it("handles single-axis overflow without perpendicular induction and centers the slack axis", () => {
      const frame = resolveViewportFrame({
        content: { width: 1000, height: 200 },
        fitViewport: { width: 800, height: 400 },
        scale: 1,
        scrollbar: classic,
      });
      expect(frame).toEqual({
        needX: true,
        needY: false,
        clientViewport: { width: 800, height: 385 },
        sizer: { width: 1000, height: 385 },
        offset: { x: 0, y: 92.5 },
      });
    });

    it("computes floor-limited fit frame and fitScroll across anchors", () => {
      const content = { width: 4000, height: 800 };
      const fitViewport = { width: 800, height: 400 };
      const scale = fitScale(content, fitViewport);
      expect(scale).toBe(0.25);

      const frame = resolveViewportFrame({
        content,
        fitViewport,
        scale,
        scrollbar: classic,
      });
      expect(frame.needX).toBe(true);
      expect(frame.needY).toBe(false);
      expect(frame.sizer).toEqual({ width: 1000, height: 385 });
      expect(frame.clientViewport).toEqual({ width: 800, height: 385 });

      expect(fitScroll(frame.sizer, frame.clientViewport, { x: 0, y: 0.5 })).toEqual({
        x: 0,
        y: 0,
      });
      expect(fitScroll(frame.sizer, frame.clientViewport, { x: 0.5, y: 0.5 })).toEqual({
        x: 100,
        y: 0,
      });
      expect(fitScroll(frame.sizer, frame.clientViewport, { x: 1, y: 1 })).toEqual({
        x: 200,
        y: 0,
      });
    });
  });

  describe("coordinate transforms and anchoredScroll", () => {
    it("round-trips screenToWorld and worldToScreen", () => {
      const scroll = { x: 120, y: 45 };
      const offset = { x: 30, y: 15 };
      const scale = 1.5;
      const world = screenToWorld({ x: 240, y: 180 }, scroll, offset, scale);
      expect(worldToScreen(world, scroll, offset, scale)).toEqual({ x: 240, y: 180 });
    });

    it("preserves the world point under the anchor from centered to overflowing zoom", () => {
      const content = { width: 600, height: 400 };
      const fitViewport = { width: 800, height: 600 };
      const beforeFrame = resolveViewportFrame({
        content,
        fitViewport,
        scale: 1,
        scrollbar: { width: 0, height: 0 },
      });
      const afterFrame = resolveViewportFrame({
        content,
        fitViewport,
        scale: 2,
        scrollbar: { width: 0, height: 0 },
      });
      const anchor = { x: 450, y: 330 };
      const beforeScroll = { x: 0, y: 0 };
      const beforeWorld = screenToWorld(anchor, beforeScroll, beforeFrame.offset, 1);

      const nextScroll = anchoredScroll({
        anchor,
        scroll: beforeScroll,
        before: { scale: 1, offset: beforeFrame.offset },
        after: {
          scale: 2,
          offset: afterFrame.offset,
          sizer: afterFrame.sizer,
          viewport: afterFrame.clientViewport,
        },
      });
      const afterWorld = screenToWorld(anchor, nextScroll, afterFrame.offset, 2);
      expect(afterWorld.x).toBeCloseTo(beforeWorld.x, 6);
      expect(afterWorld.y).toBeCloseTo(beforeWorld.y, 6);
    });

    it("preserves the world point under the anchor when already overflowing and clamps at bounds", () => {
      const content = { width: 1000, height: 800 };
      const fitViewport = { width: 400, height: 300 };
      const scrollbar = { width: 15, height: 15 };
      const beforeFrame = resolveViewportFrame({
        content,
        fitViewport,
        scale: 1,
        scrollbar,
      });
      const afterFrame = resolveViewportFrame({
        content,
        fitViewport,
        scale: 1.5,
        scrollbar,
      });
      const anchor = { x: 180, y: 140 };
      const beforeScroll = { x: 250, y: 200 };
      const beforeWorld = screenToWorld(anchor, beforeScroll, beforeFrame.offset, 1);

      const nextScroll = anchoredScroll({
        anchor,
        scroll: beforeScroll,
        before: { scale: 1, offset: beforeFrame.offset },
        after: {
          scale: 1.5,
          offset: afterFrame.offset,
          sizer: afterFrame.sizer,
          viewport: afterFrame.clientViewport,
        },
      });
      const afterWorld = screenToWorld(anchor, nextScroll, afterFrame.offset, 1.5);
      expect(afterWorld.x).toBeCloseTo(beforeWorld.x, 6);
      expect(afterWorld.y).toBeCloseTo(beforeWorld.y, 6);

      const clampedMin = anchoredScroll({
        anchor: { x: 300, y: 250 },
        scroll: { x: 0, y: 0 },
        before: { scale: 2, offset: { x: 0, y: 0 } },
        after: {
          scale: 0.5,
          offset: { x: 0, y: 0 },
          sizer: { width: 500, height: 400 },
          viewport: { width: 400, height: 300 },
        },
      });
      expect(clampedMin).toEqual({ x: 0, y: 0 });

      const clampedMax = anchoredScroll({
        anchor: { x: 10, y: 10 },
        scroll: { x: 600, y: 500 },
        before: { scale: 1, offset: { x: 0, y: 0 } },
        after: {
          scale: 2,
          offset: { x: 0, y: 0 },
          sizer: { width: 1000, height: 800 },
          viewport: { width: 400, height: 300 },
        },
      });
      expect(clampedMax).toEqual({ x: 600, y: 500 });
    });

    it("clamps points to a bounding size", () => {
      expect(clampPointToSize({ x: -12, y: 500 }, { width: 400, height: 300 })).toEqual({
        x: 0,
        y: 300,
      });
    });
  });

  describe("wheel and drag helpers", () => {
    it("normalizes wheel deltas across pixel, line, and page modes", () => {
      expect(normalizeWheelDelta(24, 0, 600)).toBe(24);
      expect(normalizeWheelDelta(3, 1, 600)).toBe(48);
      expect(normalizeWheelDelta(-2, 2, 500)).toBe(-1000);
    });

    it("computes wheel zoom factor and clamps extreme deltas at +/-100px", () => {
      expect(wheelZoomFactor(0)).toBe(1);
      expect(wheelZoomFactor(-50)).toBeCloseTo(Math.exp(0.1), 10);
      expect(wheelZoomFactor(-100)).toBeCloseTo(Math.exp(0.2), 10);
      expect(wheelZoomFactor(-999)).toBeCloseTo(Math.exp(0.2), 10);
      expect(wheelZoomFactor(100)).toBeCloseTo(Math.exp(-0.2), 10);
      expect(wheelZoomFactor(999)).toBeCloseTo(Math.exp(-0.2), 10);
    });

    it("checks the drag threshold inclusively at 4px", () => {
      expect(NODE_GRAPH_DRAG_THRESHOLD_PX).toBe(4);
      expect(exceedsDragThreshold({ x: 10, y: 20 }, { x: 13.9, y: 20 })).toBe(false);
      expect(exceedsDragThreshold({ x: 10, y: 20 }, { x: 14, y: 20 })).toBe(true);
      expect(exceedsDragThreshold({ x: 10, y: 20 }, { x: 13, y: 23 })).toBe(true);
      expect(exceedsDragThreshold({ x: 10, y: 20 }, { x: 12, y: 22 })).toBe(false);
    });

    it("computes panScroll delta opposite to pointer motion", () => {
      expect(panScroll({ x: 100, y: 80 }, { x: 50, y: 60 }, { x: 75, y: 40 })).toEqual({
        x: 75,
        y: 100,
      });
    });
  });
});
