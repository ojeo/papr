// Pure placement math for the non-modal, anchored mark-all-read confirmation
// bubble. Kept DOM-free so narrow windows, buttons near the right edge and
// triggers near the bottom are all unit-testable in node.

import type { AnchorRect } from "./markAllRead";

/** Gap between the anchor and the bubble body; also the arrow room. */
export const BUBBLE_GAP = 10;
/** Preferred (and maximum) bubble width. Narrow viewports shrink it. */
export const BUBBLE_MAX_WIDTH = 332;
/** Keep the bubble this far inside every viewport/pane edge. */
export const BUBBLE_MARGIN = 8;
/** Minimum distance between the arrow centre and the bubble corner. */
export const BUBBLE_ARROW_INSET = 20;

export interface BubbleArea {
  left: number;
  top: number;
  right: number;
  bottom: number;
}

export interface BubblePlacementInput {
  /** Trigger rect (viewport-relative), or null when the trigger has no
   *  element (keyboard shortcut in focus mode, tray with no visible list). */
  anchor: AnchorRect | null;
  /** Optional pane the bubble should stay inside (the list column or the
   *  sidebar it was triggered from), so it never spills over the reader
   *  (which may host a native child webview above the DOM). */
  boundary?: BubbleArea | null;
  /** Measured bubble height (used to decide above/below and fit). */
  height: number;
  viewportWidth: number;
  viewportHeight: number;
  /** Content area used as the top-right fallback when `anchor` is null or
   *  off-screen. Defaults to the viewport. */
  fallbackArea?: BubbleArea;
}

export interface BubblePlacement {
  /** Bubble width after viewport/pane clamping. */
  width: number;
  /** Viewport-relative left/top of the bubble body. */
  left: number;
  top: number;
  /** Where the arrow sits: "top" = bubble below the trigger (arrow points up);
   *  "bottom" = bubble above the trigger; "none" = no visible trigger to point
   *  at (fallback position, or trigger scrolled off-screen). */
  side: "top" | "bottom" | "none";
  /** Arrow centre offset from the bubble left edge, px. */
  arrowLeft: number;
}

function clamp(n: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, n));
}

/** True when any part of the rect intersects the viewport. */
export function isRectVisible(
  rect: AnchorRect,
  viewportWidth: number,
  viewportHeight: number,
): boolean {
  return (
    rect.right > 0 &&
    rect.left < viewportWidth &&
    rect.bottom > 0 &&
    rect.top < viewportHeight
  );
}

/** Horizontal range the bubble may occupy, narrowed to `boundary` when it is
 *  wide enough to hold a usable bubble. */
function horizontalBounds(
  viewportWidth: number,
  boundary?: BubbleArea | null,
): { min: number; max: number } {
  let min = BUBBLE_MARGIN;
  let max = Math.max(min, viewportWidth - BUBBLE_MARGIN);
  if (boundary && Number.isFinite(boundary.left) && Number.isFinite(boundary.right)) {
    const bLeft = clamp(boundary.left, 0, viewportWidth);
    const bRight = clamp(boundary.right, 0, viewportWidth);
    // Only honor a boundary wide enough for a usable bubble; a collapsed or
    // off-screen pane falls back to the viewport.
    if (bRight - bLeft >= 200) {
      min = Math.max(min, bLeft + BUBBLE_MARGIN);
      max = Math.min(max, bRight - BUBBLE_MARGIN);
    }
  }
  if (max < min) {
    min = BUBBLE_MARGIN;
    max = Math.max(min, viewportWidth - BUBBLE_MARGIN);
  }
  return { min, max };
}

/** Bubble width for a viewport (and optional pane boundary). */
export function bubbleWidth(
  viewportWidth: number,
  boundary?: BubbleArea | null,
): number {
  const { min, max } = horizontalBounds(viewportWidth, boundary);
  return Math.max(0, Math.min(BUBBLE_MAX_WIDTH, max - min));
}

/**
 * Place the confirmation bubble relative to its trigger.
 *
 * Vertically it prefers directly below the trigger (arrow on top); if the
 * bubble would spill past the bottom edge it flips above the trigger (arrow on
 * bottom) when that has more room. Horizontally it centres on the trigger and
 * is clamped into the viewport / pane; the arrow tracks the trigger centre on
 * its own and is kept inset from the bubble corners, so it keeps pointing at
 * the trigger even when the body had to shift. With no visible trigger the
 * bubble settles at the top-right of the content area instead of guessing.
 */
export function placeBubble({
  anchor,
  boundary,
  height,
  viewportWidth,
  viewportHeight,
  fallbackArea,
}: BubblePlacementInput): BubblePlacement {
  const margin = BUBBLE_MARGIN;
  const { min, max } = horizontalBounds(viewportWidth, boundary);
  const width = Math.max(0, Math.min(BUBBLE_MAX_WIDTH, max - min));
  const h = Math.max(0, height);
  const minTop = margin;
  const maxTop = Math.max(minTop, viewportHeight - h - margin);

  const fallback = (): BubblePlacement => {
    const area = fallbackArea ?? {
      left: 0,
      top: 0,
      right: viewportWidth,
      bottom: viewportHeight,
    };
    const right = clamp(area.right, margin, viewportWidth);
    const left = clamp(right - width - margin, min, Math.max(min, max - width));
    const top = clamp(area.top + margin, minTop, maxTop);
    return {
      width,
      left,
      top,
      side: "none",
      arrowLeft: Math.min(BUBBLE_ARROW_INSET, width / 2),
    };
  };

  if (!anchor || !isRectVisible(anchor, viewportWidth, viewportHeight)) {
    return fallback();
  }

  const anchorCenterX = anchor.left + anchor.width / 2;
  const left = clamp(anchorCenterX - width / 2, min, Math.max(min, max - width));
  const inset = Math.min(BUBBLE_ARROW_INSET, width / 2);
  const arrowLeft = clamp(anchorCenterX - left, inset, Math.max(inset, width - inset));

  const belowTop = anchor.bottom + BUBBLE_GAP;
  const aboveTop = anchor.top - BUBBLE_GAP - h;
  const fitsBelow = belowTop + h <= viewportHeight - margin;
  const fitsAbove = aboveTop >= margin;

  let side: "top" | "bottom";
  let top: number;
  if (fitsBelow) {
    side = "top";
    top = belowTop;
  } else if (fitsAbove) {
    side = "bottom";
    top = aboveTop;
  } else {
    // Neither side fits the full bubble (very short window). Put it on the
    // side with more room and clamp so it still stays completely on-screen;
    // the arrow is dropped if the clamped bubble no longer touches the trigger.
    const spaceBelow = viewportHeight - anchor.bottom;
    const spaceAbove = anchor.top;
    side = spaceBelow >= spaceAbove ? "top" : "bottom";
    top = clamp(side === "top" ? belowTop : aboveTop, minTop, maxTop);
    const adjacent =
      side === "top"
        ? Math.abs(top - belowTop) < 1
        : Math.abs(top - aboveTop) < 1;
    if (!adjacent) {
      return { width, left, top, side: "none", arrowLeft };
    }
  }
  return { width, left, top, side, arrowLeft };
}
