// Unit tests for the pure placement math behind the anchored, non-modal
// mark-all-read confirmation bubble.

import { describe, expect, it } from "vitest";
import {
  BUBBLE_ARROW_INSET,
  BUBBLE_GAP,
  BUBBLE_MARGIN,
  BUBBLE_MAX_WIDTH,
  bubbleWidth,
  isRectVisible,
  placeBubble,
} from "./confirmBubble";
import type { AnchorRect } from "./markAllRead";

const rect = (left: number, top: number, width: number, height: number): AnchorRect => ({
  left,
  top,
  right: left + width,
  bottom: top + height,
  width,
  height,
});

const VW = 1280;
const VH = 820;
const SIZE = { width: 332, height: 150 };

describe("bubbleWidth", () => {
  it("uses the preferred width when there is room", () => {
    expect(bubbleWidth(VW)).toBe(BUBBLE_MAX_WIDTH);
  });

  it("shrinks but never overflows a narrow viewport", () => {
    expect(bubbleWidth(260)).toBe(260 - BUBBLE_MARGIN * 2);
  });

  it("stays inside a narrow pane boundary", () => {
    // List column 300px wide, 8px margin each side.
    expect(bubbleWidth(VW, { left: 248, top: 0, right: 548, bottom: VH })).toBe(
      300 - BUBBLE_MARGIN * 2,
    );
  });

  it("ignores a degenerate boundary and falls back to the viewport", () => {
    expect(bubbleWidth(VW, { left: 0, top: 0, right: 50, bottom: VH })).toBe(BUBBLE_MAX_WIDTH);
    expect(bubbleWidth(VW, { left: 0, top: 0, right: 0, bottom: 0 })).toBe(BUBBLE_MAX_WIDTH);
  });
});

describe("placeBubble — anchored below / above", () => {
  it("places the bubble directly below the trigger with the arrow on top", () => {
    const anchor = rect(500, 100, 80, 30); // centre x = 540
    const p = placeBubble({ anchor, height: SIZE.height, viewportWidth: VW, viewportHeight: VH });
    expect(p.side).toBe("top");
    expect(p.top).toBe(100 + 30 + BUBBLE_GAP);
    // Centred on the trigger, then clamped inside the viewport.
    expect(p.left).toBe(540 - p.width / 2);
    // Arrow stays on the trigger centre.
    expect(p.left + p.arrowLeft).toBeCloseTo(540, 5);
  });

  it("shifts the bubble left when centring would spill past the right edge, while the arrow keeps pointing at the trigger", () => {
    const anchor = rect(VW - 60, 40, 56, 26); // right edge of the window
    const p = placeBubble({ anchor, height: SIZE.height, viewportWidth: VW, viewportHeight: VH });
    expect(p.side).toBe("top");
    expect(p.left + p.width).toBeLessThanOrEqual(VW - BUBBLE_MARGIN);
    // Arrow tracks the trigger centre inside the (now left-shifted) bubble.
    expect(p.left + p.arrowLeft).toBeCloseTo(anchor.left + anchor.width / 2, 5);
    expect(p.arrowLeft).toBeGreaterThan(BUBBLE_ARROW_INSET);
  });

  it("keeps the arrow inset from the corner when the trigger is at the far left", () => {
    const anchor = rect(4, 40, 40, 26);
    const p = placeBubble({ anchor, height: SIZE.height, viewportWidth: VW, viewportHeight: VH });
    expect(p.left).toBe(BUBBLE_MARGIN);
    expect(p.arrowLeft).toBe(BUBBLE_ARROW_INSET);
  });

  it("flips above the trigger when there is not enough room below", () => {
    const anchor = rect(400, VH - 60, 90, 28);
    const p = placeBubble({ anchor, height: SIZE.height, viewportWidth: VW, viewportHeight: VH });
    expect(p.side).toBe("bottom");
    // Bubble bottom sits one gap above the trigger top.
    expect(p.top + SIZE.height).toBe(anchor.top - BUBBLE_GAP);
    expect(p.top).toBeGreaterThanOrEqual(BUBBLE_MARGIN);
  });

  it("prefers below when both sides fit", () => {
    const anchor = rect(200, 300, 90, 28);
    const p = placeBubble({ anchor, height: SIZE.height, viewportWidth: VW, viewportHeight: VH });
    expect(p.side).toBe("top");
  });
});

describe("placeBubble — boundary and fallback", () => {
  it("keeps the bubble inside the list column boundary", () => {
    // Header button near the right edge of a 388px list column starting at 248.
    const boundary = { left: 248, top: 0, right: 248 + 388, bottom: VH };
    const anchor = rect(248 + 388 - 86, 54, 70, 24);
    const p = placeBubble({
      anchor,
      boundary,
      height: SIZE.height,
      viewportWidth: VW,
      viewportHeight: VH,
    });
    expect(p.width).toBe(BUBBLE_MAX_WIDTH);
    expect(p.left).toBeGreaterThanOrEqual(248 + BUBBLE_MARGIN);
    expect(p.left + p.width).toBeLessThanOrEqual(248 + 388 - BUBBLE_MARGIN);
  });

  it("uses the sidebar boundary for a sidebar menu anchor", () => {
    const boundary = { left: 0, top: 0, right: 248, bottom: VH };
    const anchor = rect(20, 200, 180, 30);
    const p = placeBubble({
      anchor,
      boundary,
      height: SIZE.height,
      viewportWidth: VW,
      viewportHeight: VH,
    });
    expect(p.left).toBeGreaterThanOrEqual(BUBBLE_MARGIN);
    expect(p.left + p.width).toBeLessThanOrEqual(248 - BUBBLE_MARGIN);
    expect(p.side).toBe("top");
  });

  it("falls back to the top-right of the reading area when there is no anchor", () => {
    const fallbackArea = { left: 636, top: 0, right: VW, bottom: VH - 56 };
    const p = placeBubble({
      anchor: null,
      height: SIZE.height,
      viewportWidth: VW,
      viewportHeight: VH,
      fallbackArea,
    });
    expect(p.side).toBe("none");
    expect(p.top).toBe(BUBBLE_MARGIN);
    expect(p.left + p.width).toBe(VW - BUBBLE_MARGIN);
  });

  it("treats an off-screen anchor as absent", () => {
    const p = placeBubble({
      anchor: rect(-500, 100, 80, 24),
      height: SIZE.height,
      viewportWidth: VW,
      viewportHeight: VH,
    });
    expect(p.side).toBe("none");
    expect(p.left).toBeGreaterThanOrEqual(BUBBLE_MARGIN);
  });

  it("keeps the bubble fully on-screen in a very short viewport", () => {
    const anchor = rect(300, 80, 80, 24);
    const shortVH = 150;
    const p = placeBubble({
      anchor,
      height: 200,
      viewportWidth: 500,
      viewportHeight: shortVH,
    });
    expect(p.top).toBeGreaterThanOrEqual(BUBBLE_MARGIN);
    expect(p.top).toBeLessThanOrEqual(BUBBLE_MARGIN);
    // Cannot touch the trigger on either side, so no misleading arrow.
    expect(p.side).toBe("none");
  });

});

describe("isRectVisible", () => {
  it("detects partially visible rects and rejects fully off-screen ones", () => {
    expect(isRectVisible(rect(-10, 20, 30, 30), VW, VH)).toBe(true);
    expect(isRectVisible(rect(VW - 1, 20, 30, 30), VW, VH)).toBe(true);
    expect(isRectVisible(rect(-40, 20, 30, 30), VW, VH)).toBe(false);
    expect(isRectVisible(rect(100, VH + 5, 30, 30), VW, VH)).toBe(false);
  });
});
