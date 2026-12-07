import { describe, expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { act, render, type Screen } from "../../../test/render";
import {
  NODE_GRAPH_NO_PAN_ATTR,
  NODE_GRAPH_NODE_ATTR,
  NodeGraphCanvas,
  type NodeGraphCanvasProps,
} from "./NodeGraphCanvas";
import { fitScale, type Size } from "./nodeGraphViewport";

function createSizedHost(width: number, height: number): HTMLDivElement {
  const host = document.createElement("div");
  host.style.width = `${width}px`;
  host.style.height = `${height}px`;
  host.style.display = "flex";
  host.style.flexDirection = "column";
  return host;
}

async function mountCanvasWithExactViewport(
  viewportSize: Size,
  props: Omit<NodeGraphCanvasProps, "label"> & { readonly label?: string },
): Promise<{
  readonly screen: Screen;
  readonly host: HTMLDivElement;
  readonly outer: HTMLDivElement;
  readonly viewport: HTMLDivElement;
  readonly controls: HTMLDivElement;
}> {
  const host = createSizedHost(viewportSize.width, viewportSize.height + 40);
  await using stack = new AsyncDisposableStack();
  // Canvas interaction tests do not use routing.
  const screen = stack.use(
    await render(<NodeGraphCanvas label="Test graph" {...props} />, {
      container: host,
      router: false,
    }),
  );
  const outer = screen.container.querySelector<HTMLDivElement>("[data-node-graph]")!;
  const viewport = screen.container.querySelector<HTMLDivElement>("[data-node-graph-viewport]")!;
  const controls = screen.container.querySelector<HTMLDivElement>(
    '[role="group"][aria-label="Zoom"]',
  )!;
  const expectedScale = fitScale(props.content, viewportSize, props.limits);
  host.style.height = `${viewportSize.height + controls.offsetHeight}px`;
  await vi.waitFor(() => {
    expect(viewport.offsetWidth).toBe(viewportSize.width);
    expect(viewport.offsetHeight).toBe(viewportSize.height);
    expect(getZoomReadout(screen.container).textContent).toBe(
      `${Math.round(expectedScale * 100)}%`,
    );
    expect(viewport.scrollWidth).toBeLessThanOrEqual(
      Math.max(viewportSize.width, Math.ceil(props.content.width * expectedScale)),
    );
    expect(viewport.scrollHeight).toBeLessThanOrEqual(
      Math.max(viewportSize.height, Math.ceil(props.content.height * expectedScale)),
    );
  });
  stack.move();
  return { screen, host, outer, viewport, controls };
}

function getZoomReadout(container: HTMLElement): HTMLButtonElement {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Reset zoom to 100%"]')!;
}

function getFitButton(container: HTMLElement): HTMLButtonElement {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Fit to view"]')!;
}

function getZoomInButton(container: HTMLElement): HTMLButtonElement {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Zoom in"]')!;
}

function getZoomOutButton(container: HTMLElement): HTMLButtonElement {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Zoom out"]')!;
}

function getFullscreenButton(container: HTMLElement): HTMLButtonElement | null {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Fullscreen"]');
}

function getExitFullscreenButton(container: HTMLElement): HTMLButtonElement | null {
  return container.querySelector<HTMLButtonElement>('button[aria-label="Exit fullscreen"]');
}

describe("NodeGraphCanvas", () => {
  it("zooms on Ctrl+wheel and Meta+wheel, stops propagation, anchors cursor, and consumes at limits or zero deltaY", async () => {
    const outerWheel = vi.fn();
    const host = createSizedHost(400, 360);
    // Canvas interaction tests do not use routing.
    await using screen = await render(
      <div className="flex min-h-0 flex-1 flex-col" onWheel={outerWheel}>
        <NodeGraphCanvas content={{ width: 800, height: 600 }} label="Wheel graph">
          <div
            data-testid="marker"
            style={{ position: "absolute", left: 300, top: 200, width: 40, height: 40 }}
          />
        </NodeGraphCanvas>
      </div>,
      { container: host, router: false },
    );

    const viewport = screen.container.querySelector<HTMLDivElement>("[data-node-graph-viewport]")!;
    const controls = screen.container.querySelector<HTMLDivElement>(
      '[role="group"][aria-label="Zoom"]',
    )!;
    const marker = screen.container.querySelector<HTMLDivElement>('[data-testid="marker"]')!;
    const readout = getZoomReadout(screen.container);

    await vi.waitFor(() => {
      expect(viewport.offsetWidth).toBe(400);
      expect(readout.textContent).toBe("50%");
    });

    await act(() => {
      readout.click();
    });
    expect(readout.textContent).toBe("100%");
    viewport.scrollLeft = 100;
    viewport.scrollTop = 100;

    const beforeRect = marker.getBoundingClientRect();
    const cursorX = beforeRect.left + beforeRect.width / 2;
    const cursorY = beforeRect.top + beforeRect.height / 2;

    const ctrlWheel = new WheelEvent("wheel", {
      deltaY: -100,
      ctrlKey: true,
      clientX: cursorX,
      clientY: cursorY,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(ctrlWheel);
    expect(ctrlWheel.defaultPrevented).toBe(true);
    expect(outerWheel).not.toHaveBeenCalled();

    await vi.waitFor(() => {
      expect(readout.textContent).not.toBe("100%");
    });
    const afterRect = marker.getBoundingClientRect();
    const afterCenterX = afterRect.left + afterRect.width / 2;
    const afterCenterY = afterRect.top + afterRect.height / 2;
    expect(Math.abs(afterCenterX - cursorX)).toBeLessThanOrEqual(2);
    expect(Math.abs(afterCenterY - cursorY)).toBeLessThanOrEqual(2);

    const beforeMetaText = readout.textContent;
    const metaWheelOverControls = new WheelEvent("wheel", {
      deltaY: -100,
      metaKey: true,
      clientX: cursorX,
      clientY: controls.getBoundingClientRect().top + 4,
      bubbles: true,
      cancelable: true,
    });
    controls.dispatchEvent(metaWheelOverControls);
    expect(metaWheelOverControls.defaultPrevented).toBe(true);
    expect(outerWheel).not.toHaveBeenCalled();
    await vi.waitFor(() => {
      expect(readout.textContent).not.toBe(beforeMetaText);
    });

    const beforeZeroDeltaText = readout.textContent;
    const zeroDeltaY = new WheelEvent("wheel", {
      deltaX: 80,
      deltaY: 0,
      ctrlKey: true,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(zeroDeltaY);
    expect(zeroDeltaY.defaultPrevented).toBe(true);
    expect(outerWheel).not.toHaveBeenCalled();
    expect(readout.textContent).toBe(beforeZeroDeltaText);

    const zoomIn = getZoomInButton(screen.container);
    while (!zoomIn.disabled) {
      await act(() => {
        zoomIn.click();
      });
    }
    expect(readout.textContent).toBe("200%");

    const atMaxWheel = new WheelEvent("wheel", {
      deltaY: -100,
      ctrlKey: true,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(atMaxWheel);
    expect(atMaxWheel.defaultPrevented).toBe(true);
    expect(outerWheel).not.toHaveBeenCalled();
    expect(readout.textContent).toBe("200%");

    const zoomOut = getZoomOutButton(screen.container);
    while (!zoomOut.disabled) {
      await act(() => {
        zoomOut.click();
      });
    }
    expect(readout.textContent).toBe("25%");

    const atMinWheel = new WheelEvent("wheel", {
      deltaY: 100,
      metaKey: true,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(atMinWheel);
    expect(atMinWheel.defaultPrevented).toBe(true);
    expect(outerWheel).not.toHaveBeenCalled();
    expect(readout.textContent).toBe("25%");
  });

  it("does not preventDefault on plain or Shift+wheel events", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      { content: { width: 800, height: 600 }, children: <div /> },
    );
    await using _screen = screen;

    const plainWheel = new WheelEvent("wheel", {
      deltaY: 120,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(plainWheel);
    expect(plainWheel.defaultPrevented).toBe(false);

    const shiftWheel = new WheelEvent("wheel", {
      deltaY: 120,
      shiftKey: true,
      bubbles: true,
      cancelable: true,
    });
    viewport.dispatchEvent(shiftWheel);
    expect(shiftWheel.defaultPrevented).toBe(false);
  });

  it("pans on empty canvas drag, ignores no-pan regions, prevents pointerdown default, and disables user-select", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 1200, height: 900 },
        children: (
          <div
            {...{ [NODE_GRAPH_NO_PAN_ATTR]: "" }}
            data-testid="no-pan-zone"
            style={{ position: "absolute", left: 120, top: 120, width: 80, height: 40 }}
          />
        ),
      },
    );
    await using _screen = screen;

    expect(getComputedStyle(viewport).userSelect).toBe("none");

    await act(() => {
      getZoomReadout(screen.container).click();
    });
    viewport.scrollLeft = 100;
    viewport.scrollTop = 100;

    const noPanZone = screen.container.querySelector<HTMLDivElement>(
      '[data-testid="no-pan-zone"]',
    )!;
    const noPanDown = new PointerEvent("pointerdown", {
      button: 0,
      pointerId: 9,
      pointerType: "mouse",
      clientX: 140,
      clientY: 140,
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      noPanZone.dispatchEvent(noPanDown);
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 9,
          pointerType: "mouse",
          clientX: 100,
          clientY: 100,
          bubbles: true,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 9,
          pointerType: "mouse",
          clientX: 100,
          clientY: 100,
          bubbles: true,
        }),
      );
    });
    expect(noPanDown.defaultPrevented).toBe(false);
    expect(viewport.hasAttribute("data-panning")).toBe(false);
    expect(viewport.scrollLeft).toBe(100);
    expect(viewport.scrollTop).toBe(100);

    const down = new PointerEvent("pointerdown", {
      button: 0,
      pointerId: 1,
      pointerType: "mouse",
      clientX: 200,
      clientY: 200,
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      viewport.dispatchEvent(down);
    });
    expect(down.defaultPrevented).toBe(true);
    expect(viewport.hasAttribute("data-panning")).toBe(true);

    window.dispatchEvent(
      new PointerEvent("pointermove", {
        pointerId: 1,
        pointerType: "mouse",
        clientX: 150,
        clientY: 140,
        bubbles: true,
      }),
    );
    expect(viewport.scrollLeft).toBe(150);
    expect(viewport.scrollTop).toBe(160);

    await act(() => {
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 1,
          pointerType: "mouse",
          clientX: 150,
          clientY: 140,
          bubbles: true,
        }),
      );
    });
    expect(viewport.hasAttribute("data-panning")).toBe(false);
  });

  it("enforces card drag threshold, suppresses drag release click, and preserves keyboard and later clicks", async () => {
    const onCardClick = vi.fn();
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 1200, height: 900 },
        children: (
          <div
            {...{ [NODE_GRAPH_NODE_ATTR]: "" }}
            style={{ position: "absolute", left: 140, top: 140, width: 160, height: 80 }}
          >
            <button type="button" onClick={onCardClick}>
              Open card
            </button>
          </div>
        ),
      },
    );
    await using _screen = screen;

    await act(() => {
      getZoomReadout(screen.container).click();
    });
    viewport.scrollLeft = 100;
    viewport.scrollTop = 100;

    const cardButton = Array.from(
      screen.container.querySelectorAll<HTMLButtonElement>("button"),
    ).find((candidate) => candidate.textContent === "Open card")!;

    const smallDown = new PointerEvent("pointerdown", {
      button: 0,
      pointerId: 1,
      pointerType: "mouse",
      clientX: 100,
      clientY: 100,
      bubbles: true,
      cancelable: true,
    });
    cardButton.dispatchEvent(smallDown);
    expect(smallDown.defaultPrevented).toBe(false);
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        pointerId: 1,
        pointerType: "mouse",
        clientX: 103,
        clientY: 100,
      }),
    );
    expect(viewport.scrollLeft).toBe(100);
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        pointerId: 1,
        pointerType: "mouse",
        clientX: 103,
        clientY: 100,
      }),
    );
    const smallClick = new MouseEvent("click", { bubbles: true, cancelable: true, detail: 1 });
    await act(() => {
      cardButton.dispatchEvent(smallClick);
    });
    expect(smallClick.defaultPrevented).toBe(false);
    expect(onCardClick).toHaveBeenCalledTimes(1);

    await act(() => {
      cardButton.dispatchEvent(
        new PointerEvent("pointerdown", {
          button: 0,
          pointerId: 2,
          pointerType: "mouse",
          clientX: 100,
          clientY: 100,
          bubbles: true,
          cancelable: true,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 2,
          pointerType: "mouse",
          clientX: 90,
          clientY: 100,
        }),
      );
    });
    expect(viewport.scrollLeft).toBe(110);
    expect(viewport.hasAttribute("data-panning")).toBe(true);
    const suppressedClick = new PointerEvent("click", {
      bubbles: true,
      cancelable: true,
      detail: 1,
      pointerId: 2,
    });
    await act(() => {
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 2,
          pointerType: "mouse",
          clientX: 90,
          clientY: 100,
        }),
      );
      cardButton.dispatchEvent(suppressedClick);
    });
    expect(suppressedClick.defaultPrevented).toBe(true);
    expect(onCardClick).toHaveBeenCalledTimes(1);

    const keyboardClick = new MouseEvent("click", { bubbles: true, cancelable: true, detail: 0 });
    await act(() => {
      cardButton.dispatchEvent(
        new PointerEvent("pointerdown", {
          button: 0,
          pointerId: 3,
          pointerType: "mouse",
          clientX: 100,
          clientY: 100,
          bubbles: true,
          cancelable: true,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 3,
          pointerType: "mouse",
          clientX: 80,
          clientY: 100,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 3,
          pointerType: "mouse",
          clientX: 80,
          clientY: 100,
        }),
      );
      cardButton.dispatchEvent(keyboardClick);
    });
    expect(viewport.scrollLeft).toBe(130);
    expect(keyboardClick.defaultPrevented).toBe(false);
    expect(onCardClick).toHaveBeenCalledTimes(2);

    await screen.getByRole("button", { name: "Open card" }).click();
    expect(onCardClick).toHaveBeenCalledTimes(3);
  });

  it("supports Space+drag and middle-mouse drag over cards without hijacking inputs, buttons, or sibling focused canvases", async () => {
    const onCardClick = vi.fn();
    const host = createSizedHost(820, 360);
    // Canvas interaction tests do not use routing.
    await using screen = await render(
      <div className="flex min-h-0 flex-1 flex-col gap-2">
        <div className="flex gap-2">
          <input aria-label="External input" />
          <button type="button">External button</button>
        </div>
        <div className="flex min-h-0 flex-1 gap-2">
          <NodeGraphCanvas content={{ width: 1200, height: 900 }} label="Primary graph">
            <div
              {...{ [NODE_GRAPH_NODE_ATTR]: "" }}
              style={{ position: "absolute", left: 120, top: 120, width: 160, height: 80 }}
            >
              <button type="button" onClick={onCardClick}>
                Card A
              </button>
            </div>
          </NodeGraphCanvas>
          <NodeGraphCanvas content={{ width: 1200, height: 900 }} label="Sibling graph">
            <div />
          </NodeGraphCanvas>
        </div>
      </div>,
      { container: host, router: false },
    );

    const outers = Array.from(
      screen.container.querySelectorAll<HTMLDivElement>("[data-node-graph]"),
    );
    const viewports = Array.from(
      screen.container.querySelectorAll<HTMLDivElement>("[data-node-graph-viewport]"),
    );
    const outer1 = outers[0]!;
    const outer2 = outers[1]!;
    const viewport1 = viewports[0]!;
    const viewport2 = viewports[1]!;
    const externalInput = screen.container.querySelector<HTMLInputElement>(
      'input[aria-label="External input"]',
    )!;
    const externalButton = Array.from(
      screen.container.querySelectorAll<HTMLButtonElement>("button"),
    ).find((candidate) => candidate.textContent === "External button")!;
    const cardButton = Array.from(
      screen.container.querySelectorAll<HTMLButtonElement>("button"),
    ).find((candidate) => candidate.textContent === "Card A")!;

    await vi.waitFor(() => {
      expect(viewport1.offsetWidth).toBeGreaterThan(0);
      expect(viewport2.offsetWidth).toBeGreaterThan(0);
    });

    await act(() => {
      getZoomReadout(outer1).click();
    });
    viewport1.scrollLeft = 100;
    viewport1.scrollTop = 100;

    await userEvent.hover(outer1);

    externalInput.focus();
    const inputSpace = new KeyboardEvent("keydown", {
      key: " ",
      code: "Space",
      bubbles: true,
      cancelable: true,
    });
    externalInput.dispatchEvent(inputSpace);
    expect(inputSpace.defaultPrevented).toBe(false);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(false);

    externalButton.focus();
    const buttonSpace = new KeyboardEvent("keydown", {
      key: " ",
      code: "Space",
      bubbles: true,
      cancelable: true,
    });
    externalButton.dispatchEvent(buttonSpace);
    expect(buttonSpace.defaultPrevented).toBe(false);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(false);

    viewport1.focus();
    await userEvent.hover(outer2);
    const prioritySpace = new KeyboardEvent("keydown", {
      key: " ",
      code: "Space",
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      viewport1.dispatchEvent(prioritySpace);
    });
    expect(prioritySpace.defaultPrevented).toBe(true);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(true);
    expect(viewport2.hasAttribute("data-space-pan")).toBe(false);

    const spaceReleaseClick = new PointerEvent("click", {
      bubbles: true,
      cancelable: true,
      detail: 1,
      pointerId: 10,
    });
    await act(() => {
      cardButton.dispatchEvent(
        new PointerEvent("pointerdown", {
          button: 0,
          pointerId: 10,
          pointerType: "mouse",
          clientX: 150,
          clientY: 150,
          bubbles: true,
          cancelable: true,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 10,
          pointerType: "mouse",
          clientX: 120,
          clientY: 130,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 10,
          pointerType: "mouse",
          clientX: 120,
          clientY: 130,
        }),
      );
      cardButton.dispatchEvent(spaceReleaseClick);
    });
    expect(viewport1.scrollLeft).toBe(130);
    expect(viewport1.scrollTop).toBe(120);
    expect(spaceReleaseClick.defaultPrevented).toBe(true);
    expect(onCardClick).not.toHaveBeenCalled();

    await act(() => {
      window.dispatchEvent(new KeyboardEvent("keyup", { key: " ", code: "Space", bubbles: true }));
    });
    expect(viewport1.hasAttribute("data-space-pan")).toBe(false);

    viewport1.blur();
    const siblingHoverSpace = new KeyboardEvent("keydown", {
      key: " ",
      code: "Space",
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      window.dispatchEvent(siblingHoverSpace);
    });
    expect(siblingHoverSpace.defaultPrevented).toBe(true);
    expect(viewport2.hasAttribute("data-space-pan")).toBe(true);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(false);
    await act(() => {
      window.dispatchEvent(new KeyboardEvent("keyup", { key: " ", code: "Space", bubbles: true }));
    });
    expect(viewport2.hasAttribute("data-space-pan")).toBe(false);

    await userEvent.hover(outer1);
    const hoverSpace = new KeyboardEvent("keydown", {
      key: " ",
      code: "Space",
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      window.dispatchEvent(hoverSpace);
    });
    expect(hoverSpace.defaultPrevented).toBe(true);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(true);

    await act(() => {
      cardButton.dispatchEvent(
        new PointerEvent("pointerdown", {
          button: 0,
          pointerId: 11,
          pointerType: "mouse",
          clientX: 150,
          clientY: 150,
          bubbles: true,
          cancelable: true,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 11,
          pointerType: "mouse",
          clientX: 140,
          clientY: 145,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 11,
          pointerType: "mouse",
          clientX: 140,
          clientY: 145,
        }),
      );
      window.dispatchEvent(new KeyboardEvent("keyup", { key: " ", code: "Space", bubbles: true }));
    });
    expect(viewport1.scrollLeft).toBe(140);
    expect(viewport1.scrollTop).toBe(125);
    expect(viewport1.hasAttribute("data-space-pan")).toBe(false);

    const middleDown = new PointerEvent("pointerdown", {
      button: 1,
      pointerId: 12,
      pointerType: "mouse",
      clientX: 150,
      clientY: 150,
      bubbles: true,
      cancelable: true,
    });
    await act(() => {
      cardButton.dispatchEvent(middleDown);
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 12,
          pointerType: "mouse",
          clientX: 125,
          clientY: 115,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 12,
          pointerType: "mouse",
          clientX: 125,
          clientY: 115,
        }),
      );
    });
    expect(middleDown.defaultPrevented).toBe(true);
    expect(viewport1.scrollLeft).toBe(165);
    expect(viewport1.scrollTop).toBe(160);

    const auxClick = new MouseEvent("auxclick", { button: 1, bubbles: true, cancelable: true });
    cardButton.dispatchEvent(auxClick);
    expect(auxClick.defaultPrevented).toBe(true);
  });

  it("handles keyboard zoom shortcuts when viewport is focused and ignores input typing", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 800, height: 600 },
        children: (
          <div {...{ [NODE_GRAPH_NODE_ATTR]: "" }}>
            <input aria-label="Node search" />
          </div>
        ),
      },
    );
    await using _screen = screen;

    const readout = getZoomReadout(screen.container);
    const fitButton = getFitButton(screen.container);
    const input = screen.container.querySelector<HTMLInputElement>(
      'input[aria-label="Node search"]',
    )!;

    expect(readout.textContent).toBe("50%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");

    input.focus();
    for (const key of ["+", "=", "-", "_", "0", "1"]) {
      const event = new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true });
      input.dispatchEvent(event);
      expect(event.defaultPrevented).toBe(false);
    }
    expect(readout.textContent).toBe("50%");

    viewport.focus();
    const pressOnViewport = async (key: string) => {
      const event = new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true });
      await act(() => {
        viewport.dispatchEvent(event);
      });
      return event;
    };

    expect((await pressOnViewport("1")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("100%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("false");

    expect((await pressOnViewport("+")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("120%");

    expect((await pressOnViewport("=")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("144%");

    expect((await pressOnViewport("-")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("120%");

    expect((await pressOnViewport("_")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("100%");

    expect((await pressOnViewport("0")).defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("50%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");
  });

  it("returns to Fit on empty-canvas double-click but ignores double-clicks on nodes", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 800, height: 600 },
        children: (
          <div
            {...{ [NODE_GRAPH_NODE_ATTR]: "" }}
            data-testid="node-card"
            style={{ position: "absolute", left: 40, top: 40, width: 120, height: 60 }}
          />
        ),
      },
    );
    await using _screen = screen;

    const fitButton = getFitButton(screen.container);
    const nodeCard = screen.container.querySelector<HTMLDivElement>('[data-testid="node-card"]')!;

    await act(() => {
      getZoomReadout(screen.container).click();
    });
    expect(fitButton.getAttribute("aria-pressed")).toBe("false");

    await act(() => {
      nodeCard.dispatchEvent(new MouseEvent("dblclick", { bubbles: true, cancelable: true }));
    });
    expect(fitButton.getAttribute("aria-pressed")).toBe("false");

    await act(() => {
      viewport.dispatchEvent(new MouseEvent("dblclick", { bubbles: true, cancelable: true }));
    });
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");
  });

  it("returns exact-fit graphs to hidden overflow with identical dimensions after zooming to 200%", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      { content: { width: 400, height: 300 }, children: <div /> },
    );
    await using _screen = screen;

    const initial = {
      overflowX: viewport.style.overflowX,
      overflowY: viewport.style.overflowY,
      scrollWidth: viewport.scrollWidth,
      scrollHeight: viewport.scrollHeight,
      clientWidth: viewport.clientWidth,
      clientHeight: viewport.clientHeight,
    };
    expect(initial).toEqual({
      overflowX: "hidden",
      overflowY: "hidden",
      scrollWidth: 400,
      scrollHeight: 300,
      clientWidth: 400,
      clientHeight: 300,
    });

    const zoomIn = getZoomInButton(screen.container);
    while (!zoomIn.disabled) {
      await act(() => {
        zoomIn.click();
      });
    }
    expect(getZoomReadout(screen.container).textContent).toBe("200%");
    expect(viewport.style.overflowX).toBe("auto");
    expect(viewport.style.overflowY).toBe("auto");
    expect(viewport.scrollWidth).toBe(800);
    expect(viewport.scrollHeight).toBe(600);

    await act(() => {
      getFitButton(screen.container).click();
    });
    expect({
      overflowX: viewport.style.overflowX,
      overflowY: viewport.style.overflowY,
      scrollWidth: viewport.scrollWidth,
      scrollHeight: viewport.scrollHeight,
      clientWidth: viewport.clientWidth,
      clientHeight: viewport.clientHeight,
    }).toEqual(initial);
  });

  it("clips the sizer to scaled dimensions at 25%, 100%, and 200%", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      { content: { width: 800, height: 600 }, children: <div /> },
    );
    await using _screen = screen;

    const zoomOut = getZoomOutButton(screen.container);
    while (!zoomOut.disabled) {
      await act(() => {
        zoomOut.click();
      });
    }
    expect(getZoomReadout(screen.container).textContent).toBe("25%");
    expect(viewport.scrollWidth).toBe(400);
    expect(viewport.scrollHeight).toBe(300);

    await act(() => {
      getZoomReadout(screen.container).click();
    });
    expect(getZoomReadout(screen.container).textContent).toBe("100%");
    expect(viewport.scrollWidth).toBe(800);
    expect(viewport.scrollHeight).toBe(600);

    const zoomIn = getZoomInButton(screen.container);
    while (!zoomIn.disabled) {
      await act(() => {
        zoomIn.click();
      });
    }
    expect(getZoomReadout(screen.container).textContent).toBe("200%");
    expect(viewport.scrollWidth).toBe(1600);
    expect(viewport.scrollHeight).toBe(1200);
  });

  it("applies floor-limited fit at 25% with horizontal scrollability and fitAnchor", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 4000, height: 800 },
        fitAnchor: { x: 0.5, y: 0.5 },
        children: <div />,
      },
    );
    await using _screen = screen;

    expect(getZoomReadout(screen.container).textContent).toBe("25%");
    expect(viewport.scrollWidth).toBeGreaterThanOrEqual(1000);
    const expectedScrollLeft = (viewport.scrollWidth - viewport.clientWidth) * 0.5;
    expect(Math.abs(viewport.scrollLeft - expectedScrollLeft)).toBeLessThanOrEqual(1);
  });

  it("keeps the bottom-right node clickable at 25% and 200% zoom without controls occlusion", async () => {
    const onCornerClick = vi.fn();
    const { screen, viewport, controls } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 800, height: 600 },
        children: (
          <div
            {...{ [NODE_GRAPH_NODE_ATTR]: "" }}
            style={{ position: "absolute", left: 720, top: 540, width: 80, height: 60 }}
          >
            <button type="button" className="size-full" onClick={onCornerClick}>
              Corner node
            </button>
          </div>
        ),
      },
    );
    await using _screen = screen;

    const zoomOut = getZoomOutButton(screen.container);
    while (!zoomOut.disabled) {
      await act(() => {
        zoomOut.click();
      });
    }
    expect(getZoomReadout(screen.container).textContent).toBe("25%");

    const cornerLocator = screen.getByRole("button", { name: "Corner node" });
    const cornerEl = cornerLocator.element() as HTMLElement;
    expect(cornerEl.getBoundingClientRect().bottom).toBeLessThanOrEqual(
      controls.getBoundingClientRect().top + 1,
    );
    await cornerLocator.click();
    expect(onCornerClick).toHaveBeenCalledTimes(1);

    const zoomIn = getZoomInButton(screen.container);
    while (!zoomIn.disabled) {
      await act(() => {
        zoomIn.click();
      });
    }
    expect(getZoomReadout(screen.container).textContent).toBe("200%");
    viewport.scrollLeft = viewport.scrollWidth;
    viewport.scrollTop = viewport.scrollHeight;

    expect(cornerEl.getBoundingClientRect().bottom).toBeLessThanOrEqual(
      controls.getBoundingClientRect().top + 1,
    );
    await cornerLocator.click();
    expect(onCornerClick).toHaveBeenCalledTimes(2);
  });

  it("resets zoom, scroll position, and pending wheel rAF when resetKey changes", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        content: { width: 4000, height: 800 },
        fitAnchor: { x: 0, y: 0.5 },
        resetKey: "graph-a",
        children: <div />,
      },
    );
    await using _screen = screen;

    const readout = getZoomReadout(screen.container);
    const fitButton = getFitButton(screen.container);
    expect(readout.textContent).toBe("25%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");
    expect(viewport.scrollLeft).toBe(0);

    viewport.scrollLeft = 240;
    using cancelSpy = vi.spyOn(window, "cancelAnimationFrame");

    viewport.dispatchEvent(
      new WheelEvent("wheel", {
        deltaY: -100,
        ctrlKey: true,
        clientX: 200,
        clientY: 150,
        bubbles: true,
        cancelable: true,
      }),
    );

    await screen.rerender(
      <NodeGraphCanvas
        label="Test graph"
        content={{ width: 4000, height: 800 }}
        fitAnchor={{ x: 0, y: 0.5 }}
        resetKey="graph-b"
      >
        <div />
      </NodeGraphCanvas>,
    );

    expect(cancelSpy).toHaveBeenCalled();
    expect(viewport.scrollLeft).toBe(0);
    expect(readout.textContent).toBe("25%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");

    await act(() => {
      readout.click();
    });
    expect(readout.textContent).toBe("100%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("false");
    viewport.scrollLeft = 300;
    viewport.scrollTop = 120;

    await screen.rerender(
      <NodeGraphCanvas
        label="Test graph"
        content={{ width: 4000, height: 800 }}
        fitAnchor={{ x: 0, y: 0.5 }}
        resetKey="graph-c"
      >
        <div />
      </NodeGraphCanvas>,
    );

    expect(readout.textContent).toBe("25%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");
    expect(viewport.scrollLeft).toBe(0);
    expect(viewport.scrollTop).toBe(0);

    const outer = screen.container.querySelector<HTMLDivElement>("[data-node-graph]")!;
    const gestureStart = Object.assign(
      new Event("gesturestart", { bubbles: true, cancelable: true }),
      {
        scale: 1,
      },
    );
    outer.dispatchEvent(gestureStart);
    expect(gestureStart.defaultPrevented).toBe(true);

    await screen.rerender(
      <NodeGraphCanvas
        label="Test graph"
        content={{ width: 4000, height: 800 }}
        fitAnchor={{ x: 0, y: 0.5 }}
        resetKey="graph-d"
      >
        <div />
      </NodeGraphCanvas>,
    );

    const gestureChange = Object.assign(
      new Event("gesturechange", { bubbles: true, cancelable: true }),
      { scale: 1.5, clientX: 200, clientY: 150 },
    );
    outer.dispatchEvent(gestureChange);
    expect(gestureChange.defaultPrevented).toBe(true);
    expect(readout.textContent).toBe("25%");
    expect(fitButton.getAttribute("aria-pressed")).toBe("true");
  });

  it("preserves the cursor anchor on the first zoom from Fit and induces perpendicular classic scrollbars", async () => {
    const nativeClientWidth = Object.getOwnPropertyDescriptor(
      Element.prototype,
      "clientWidth",
    )!.get!;
    const nativeClientHeight = Object.getOwnPropertyDescriptor(
      Element.prototype,
      "clientHeight",
    )!.get!;
    const classicGutter = 15;
    const hasClassicY = (el: Element) => {
      if (!(el instanceof HTMLElement)) return false;
      const oy = getComputedStyle(el).overflowY;
      return (
        oy === "scroll" || (oy === "auto" && el.scrollHeight > el.offsetHeight - classicGutter)
      );
    };
    const hasClassicX = (el: Element) => {
      if (!(el instanceof HTMLElement)) return false;
      const ox = getComputedStyle(el).overflowX;
      return ox === "scroll" || (ox === "auto" && el.scrollWidth > el.offsetWidth - classicGutter);
    };
    using _cw = vi.spyOn(Element.prototype, "clientWidth", "get").mockImplementation(function (
      this: Element,
    ) {
      const native = nativeClientWidth.call(this);
      return hasClassicY(this) ? Math.max(0, native - classicGutter) : native;
    });
    using _ch = vi.spyOn(Element.prototype, "clientHeight", "get").mockImplementation(function (
      this: Element,
    ) {
      const native = nativeClientHeight.call(this);
      return hasClassicX(this) ? Math.max(0, native - classicGutter) : native;
    });

    // Part 1: 800x480 in 400x300. At ~61% zoom, scaled is ~489x293:
    // without a 15px horizontal scrollbar gutter (293 <= 300), overflowY stays "hidden"
    // and world offset.y is ~3.4px. With the 15px gutter (293 > 285), Pass 2 induces
    // perpendicular overflowY: "auto" and drops offset.y to 0px.
    {
      const { screen, viewport } = await mountCanvasWithExactViewport(
        { width: 400, height: 300 },
        {
          content: { width: 800, height: 480 },
          children: (
            <div
              data-testid="gutter-marker"
              style={{ position: "absolute", left: 520, top: 20, width: 20, height: 20 }}
            />
          ),
        },
      );
      await using _screen = screen;

      const readout = getZoomReadout(screen.container);
      const marker = screen.container.querySelector<HTMLDivElement>(
        '[data-testid="gutter-marker"]',
      )!;
      const sizer = viewport.firstElementChild as HTMLDivElement;
      const world = sizer.firstElementChild as HTMLDivElement;

      expect(readout.textContent).toBe("50%");
      expect(getComputedStyle(viewport).overflowX).toBe("hidden");
      expect(getComputedStyle(viewport).overflowY).toBe("hidden");
      expect(viewport.offsetWidth - viewport.clientWidth).toBe(0);
      expect(viewport.offsetHeight - viewport.clientHeight).toBe(0);

      const beforeRect = marker.getBoundingClientRect();
      const cursorX = beforeRect.left + beforeRect.width / 2;
      const cursorY = beforeRect.top + beforeRect.height / 2;

      const wheel = new WheelEvent("wheel", {
        deltaY: -100,
        ctrlKey: true,
        clientX: cursorX,
        clientY: cursorY,
        bubbles: true,
        cancelable: true,
      });
      viewport.dispatchEvent(wheel);
      expect(wheel.defaultPrevented).toBe(true);

      await vi.waitFor(() => {
        expect(readout.textContent).not.toBe("50%");
      });

      // Perpendicular scrollbar induction proves the 15px classic gutter affected layout.
      expect(getComputedStyle(viewport).overflowX).toBe("auto");
      expect(getComputedStyle(viewport).overflowY).toBe("auto");
      expect(viewport.offsetWidth - viewport.clientWidth).toBe(classicGutter);
      expect(viewport.offsetHeight - viewport.clientHeight).toBe(classicGutter);
      expect(sizer.offsetHeight).toBeLessThan(300);
      expect(world.style.transform).toContain("translate(0px, 0px)");

      const afterRect = marker.getBoundingClientRect();
      const afterCenterX = afterRect.left + afterRect.width / 2;
      expect(Math.abs(afterCenterX - cursorX)).toBeLessThanOrEqual(2);
      // With offset.y === 0px (instead of ~3.4px without gutter), marker top lands at ~12.2px from viewport top.
      const expectedMarkerTop = viewport.getBoundingClientRect().top + 20 * (0.5 * Math.exp(0.2));
      expect(Math.abs(afterRect.top - expectedMarkerTop)).toBeLessThanOrEqual(1.5);
    }

    // Part 2: 800x520 in 400x300 overflows both axes cleanly on first zoom from Fit;
    // verify 2-axis cursor anchoring directly from Fit with zero initial scroll.
    {
      const { screen, viewport } = await mountCanvasWithExactViewport(
        { width: 400, height: 300 },
        {
          content: { width: 800, height: 520 },
          children: (
            <div
              data-testid="fit-anchor-marker"
              style={{ position: "absolute", left: 520, top: 300, width: 20, height: 20 }}
            />
          ),
        },
      );
      await using _screen = screen;

      const readout = getZoomReadout(screen.container);
      const marker = screen.container.querySelector<HTMLDivElement>(
        '[data-testid="fit-anchor-marker"]',
      )!;
      expect(readout.textContent).toBe("50%");
      expect(viewport.scrollLeft).toBe(0);
      expect(viewport.scrollTop).toBe(0);

      const beforeRect = marker.getBoundingClientRect();
      const cursorX = beforeRect.left + beforeRect.width / 2;
      const cursorY = beforeRect.top + beforeRect.height / 2;

      viewport.dispatchEvent(
        new WheelEvent("wheel", {
          deltaY: -100,
          ctrlKey: true,
          clientX: cursorX,
          clientY: cursorY,
          bubbles: true,
          cancelable: true,
        }),
      );

      await vi.waitFor(() => {
        expect(readout.textContent).not.toBe("50%");
      });

      const afterRect = marker.getBoundingClientRect();
      const afterCenterX = afterRect.left + afterRect.width / 2;
      const afterCenterY = afterRect.top + afterRect.height / 2;
      expect(Math.abs(afterCenterX - cursorX)).toBeLessThanOrEqual(2);
      expect(Math.abs(afterCenterY - cursorY)).toBeLessThanOrEqual(2);
    }
  });

  it("removes window drag listeners cleanly when unmounted mid-drag", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      { content: { width: 1200, height: 900 }, children: <div /> },
    );
    await using _screen = screen;

    await act(() => {
      getZoomReadout(screen.container).click();
    });
    viewport.scrollLeft = 100;
    viewport.scrollTop = 100;

    const dragSignals: Array<AbortSignal> = [];
    using addSpy = vi.spyOn(window, "addEventListener").mockImplementation(function (
      this: Window,
      type: string,
      listener: EventListenerOrEventListenerObject,
      options?: boolean | AddEventListenerOptions,
    ) {
      if (type === "pointermove" && typeof options === "object" && options?.signal) {
        dragSignals.push(options.signal);
      }
      return EventTarget.prototype.addEventListener.call(this, type, listener, options);
    });

    await act(() => {
      viewport.dispatchEvent(
        new PointerEvent("pointerdown", {
          button: 0,
          pointerId: 5,
          pointerType: "mouse",
          clientX: 200,
          clientY: 200,
          bubbles: true,
          cancelable: true,
        }),
      );
    });
    expect(viewport.hasAttribute("data-panning")).toBe(true);
    expect(dragSignals.length).toBe(1);
    expect(dragSignals[0]!.aborted).toBe(false);

    window.dispatchEvent(
      new PointerEvent("pointermove", {
        pointerId: 5,
        pointerType: "mouse",
        clientX: 180,
        clientY: 180,
      }),
    );
    expect(viewport.scrollLeft).toBe(120);
    expect(viewport.scrollTop).toBe(120);

    await screen.unmount();
    expect(dragSignals[0]!.aborted).toBe(true);
    expect(addSpy).toHaveBeenCalled();

    expect(() => {
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          pointerId: 5,
          pointerType: "mouse",
          clientX: 50,
          clientY: 50,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          pointerId: 5,
          pointerType: "mouse",
          clientX: 50,
          clientY: 50,
        }),
      );
    }).not.toThrow();
  });

  it("renders Fit text, traps Tab and restores focus in Base UI fullscreen dialog, isolates Escape, and renders fullscreenAside", async () => {
    const host = createSizedHost(320, 300);
    const parentEscapeSpy = vi.fn();
    const onParentKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") parentEscapeSpy(event);
    };
    window.addEventListener("keydown", onParentKeyDown);
    try {
      // Canvas interaction tests do not use routing.
      await using screen = await render(
        <div className="flex min-h-0 flex-1 flex-col">
          <button type="button" data-testid="background-button">
            Background action
          </button>
          <NodeGraphCanvas
            variant="embedded"
            label="Plan dependency graph canvas"
            content={{ width: 1200, height: 800 }}
            className="rounded-lg border"
            style={{ height: 240 }}
            fullscreenAside={
              <div data-testid="aside-panel" style={{ width: 200 }}>
                <button type="button">Aside detail</button>
              </div>
            }
          >
            <div
              data-testid="plan-node"
              style={{ position: "absolute", left: 100, top: 80, width: 140, height: 60 }}
            />
          </NodeGraphCanvas>
        </div>,
        { container: host, router: false },
      );

      const backgroundButton = screen.container.querySelector<HTMLButtonElement>(
        '[data-testid="background-button"]',
      )!;
      const inlineFitButton = getFitButton(screen.container);
      expect(inlineFitButton.textContent?.trim()).toBe("Fit");
      expect(inlineFitButton.getAttribute("aria-label")).toBe("Fit to view");
      expect(document.body.querySelector('[data-testid="aside-panel"]')).toBeNull();

      const inlineViewport = screen.container.querySelector<HTMLDivElement>(
        "[data-node-graph-viewport]",
      )!;
      await vi.waitFor(() => {
        expect(inlineViewport.offsetHeight).toBeGreaterThan(0);
        expect(inlineViewport.offsetHeight).toBeLessThanOrEqual(240);
      });
      const inlineHeight = inlineViewport.offsetHeight;

      const enterButton = getFullscreenButton(screen.container)!;
      expect(enterButton).not.toBeNull();
      await userEvent.click(enterButton);

      let dialog: HTMLDivElement | null = null;
      await vi.waitFor(() => {
        dialog = document.body.querySelector<HTMLDivElement>(
          '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
        );
        expect(dialog).not.toBeNull();
      });
      expect(screen.container.querySelector("[data-node-graph]")).toBeNull();
      expect(dialog!.querySelector('[data-testid="aside-panel"]')).not.toBeNull();

      const fsOuter = dialog!.querySelector<HTMLDivElement>("[data-node-graph]")!;
      const fsViewport = dialog!.querySelector<HTMLDivElement>("[data-node-graph-viewport]")!;
      expect(fsOuter.style.height).toBe("");
      await vi.waitFor(() => {
        expect(fsViewport.offsetHeight).toBeGreaterThan(inlineHeight);
        expect(document.activeElement).toBe(fsViewport);
      });

      const fsReadout = getZoomReadout(dialog!);
      const initialFsZoom = fsReadout.textContent;
      await userEvent.keyboard("+");
      await vi.waitFor(() => {
        expect(fsReadout.textContent).not.toBe(initialFsZoom);
      });

      const fsWheel = new WheelEvent("wheel", {
        deltaY: -100,
        ctrlKey: true,
        clientX: 200,
        clientY: 200,
        bubbles: true,
        cancelable: true,
      });
      fsViewport.dispatchEvent(fsWheel);
      expect(fsWheel.defaultPrevented).toBe(true);
      const afterKeyZoom = fsReadout.textContent;
      await vi.waitFor(() => {
        expect(fsReadout.textContent).not.toBe(afterKeyZoom);
      });

      for (let step = 0; step < 12; step += 1) {
        await userEvent.tab();
        expect(dialog!.contains(document.activeElement)).toBe(true);
        expect(document.activeElement).not.toBe(backgroundButton);
      }

      await userEvent.keyboard("{Escape}");
      await vi.waitFor(() => {
        expect(
          document.body.querySelector(
            '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
          ),
        ).toBeNull();
      });
      expect(parentEscapeSpy).not.toHaveBeenCalled();

      const restoredTrigger = getFullscreenButton(screen.container)!;
      expect(restoredTrigger).not.toBeNull();
      await vi.waitFor(() => {
        expect(document.activeElement).toBe(restoredTrigger);
      });
      const restoredOuter = screen.container.querySelector<HTMLDivElement>("[data-node-graph]")!;
      expect(restoredOuter.style.height).toBe("240px");
      expect(document.body.querySelector('[data-testid="aside-panel"]')).toBeNull();

      await userEvent.click(restoredTrigger);
      let reopenedDialog: HTMLDivElement | null = null;
      await vi.waitFor(() => {
        reopenedDialog = document.body.querySelector<HTMLDivElement>(
          '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
        );
        expect(reopenedDialog).not.toBeNull();
      });

      await userEvent.click(getExitFullscreenButton(reopenedDialog!)!);
      await vi.waitFor(() => {
        expect(
          document.body.querySelector(
            '[role="dialog"][aria-label="Plan dependency graph canvas fullscreen"]',
          ),
        ).toBeNull();
        expect(document.activeElement).toBe(getFullscreenButton(screen.container));
      });

      // Verify restored inline viewport still owns viewportRef (pan + anchored zoom work after portal closes).
      const restoredViewport = screen.container.querySelector<HTMLDivElement>(
        "[data-node-graph-viewport]",
      )!;
      const restoredReadout = getZoomReadout(screen.container);
      const scaleBeforeInlineZoom = restoredReadout.textContent;
      await userEvent.click(getZoomInButton(screen.container));
      await vi.waitFor(() => {
        expect(restoredReadout.textContent).not.toBe(scaleBeforeInlineZoom);
      });
      await userEvent.click(getZoomInButton(screen.container));
      await userEvent.click(getZoomInButton(screen.container));
      await vi.waitFor(() => {
        expect(restoredViewport.scrollWidth).toBeGreaterThan(restoredViewport.clientWidth);
      });
      const rectBeforePan = restoredViewport.getBoundingClientRect();
      const scrollLeftBeforePan = restoredViewport.scrollLeft;
      restoredViewport.dispatchEvent(
        new PointerEvent("pointerdown", {
          bubbles: true,
          cancelable: true,
          pointerId: 7,
          pointerType: "mouse",
          button: 0,
          buttons: 1,
          clientX: rectBeforePan.left + 80,
          clientY: rectBeforePan.top + 80,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointermove", {
          bubbles: true,
          cancelable: true,
          pointerId: 7,
          pointerType: "mouse",
          buttons: 1,
          clientX: rectBeforePan.left + 30,
          clientY: rectBeforePan.top + 80,
        }),
      );
      window.dispatchEvent(
        new PointerEvent("pointerup", {
          bubbles: true,
          cancelable: true,
          pointerId: 7,
          pointerType: "mouse",
          button: 0,
          buttons: 0,
          clientX: rectBeforePan.left + 30,
          clientY: rectBeforePan.top + 80,
        }),
      );
      expect(restoredViewport.scrollLeft).toBeGreaterThan(scrollLeftBeforePan);
    } finally {
      window.removeEventListener("keydown", onParentKeyDown);
    }
  });

  it("re-applies fitAnchor with new fullscreen viewport dimensions for overflowing fill graphs and exits on resetKey change", async () => {
    const { screen, viewport } = await mountCanvasWithExactViewport(
      { width: 320, height: 240 },
      {
        variant: "fill",
        resetKey: "graph-1",
        content: { width: 4000, height: 800 },
        fitAnchor: { x: 0.5, y: 0.5 },
        children: <div />,
      },
    );
    await using _screen = screen;

    const inlineScrollLeft = viewport.scrollLeft;
    const expectedInlineScrollLeft = (viewport.scrollWidth - viewport.clientWidth) * 0.5;
    expect(Math.abs(inlineScrollLeft - expectedInlineScrollLeft)).toBeLessThanOrEqual(1);

    await userEvent.click(getFullscreenButton(screen.container)!);

    let dialog: HTMLDivElement | null = null;
    await vi.waitFor(() => {
      dialog = document.body.querySelector<HTMLDivElement>(
        '[role="dialog"][aria-label="Test graph fullscreen"]',
      );
      expect(dialog).not.toBeNull();
    });

    const fsViewport = dialog!.querySelector<HTMLDivElement>("[data-node-graph-viewport]")!;
    await vi.waitFor(() => {
      expect(fsViewport.offsetWidth).toBeGreaterThan(320);
      const expectedFsScrollLeft = (fsViewport.scrollWidth - fsViewport.clientWidth) * 0.5;
      expect(expectedFsScrollLeft).not.toBe(expectedInlineScrollLeft);
      expect(Math.abs(fsViewport.scrollLeft - expectedFsScrollLeft)).toBeLessThanOrEqual(1);
    });

    await screen.rerender(
      <NodeGraphCanvas
        variant="fill"
        label="Test graph"
        resetKey="graph-2"
        content={{ width: 4000, height: 800 }}
        fitAnchor={{ x: 0.5, y: 0.5 }}
      >
        <div />
      </NodeGraphCanvas>,
    );

    await vi.waitFor(() => {
      expect(
        document.body.querySelector('[role="dialog"][aria-label="Test graph fullscreen"]'),
      ).toBeNull();
      expect(document.activeElement).toBe(getFullscreenButton(screen.container));
    });
    expect(screen.container.querySelector("[data-node-graph]")).not.toBeNull();
  });

  it("hides the fullscreen button when allowFullscreen is false", async () => {
    const { screen } = await mountCanvasWithExactViewport(
      { width: 400, height: 300 },
      {
        allowFullscreen: false,
        content: { width: 800, height: 600 },
        children: <div />,
      },
    );
    await using _screen = screen;

    expect(getFullscreenButton(screen.container)).toBeNull();
    expect(getFitButton(screen.container).textContent?.trim()).toBe("Fit");
  });
});
