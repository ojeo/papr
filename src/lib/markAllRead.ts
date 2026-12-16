// Shared model for bulk mark-as-read requests and the confirmation preference.
//
// Bulk mark-all-read can be triggered from several surfaces (the list header,
// the ⇧A shortcut, the command palette, sidebar feed/folder menus and the tray).
// They all build one of these requests so the anchored confirmation bubble can
// name the exact scope that will be changed and execute the matching query.

import type { ArticleQuery } from "../types";

/** A plain viewport-relative rectangle, decoupled from the DOM Rect type so
 *  the placement math and request model stay unit-testable in node. */
export interface AnchorRect {
  left: number;
  top: number;
  right: number;
  bottom: number;
  width: number;
  height: number;
}

/** Anything that exposes a DOM-style bounding rect (an HTMLElement, or a
 *  test double). */
export interface AnchorSource {
  getBoundingClientRect(): AnchorRect;
}

export interface MarkAllReadRequest {
  /** The selection the backend should mark read. */
  query: ArticleQuery;
  /** Human-readable name of that selection, interpolated into the bubble. */
  scope: string;
}

/** A pending second confirmation: what to do, and which trigger to point at. */
export interface MarkAllConfirmRequest extends MarkAllReadRequest {
  /** Viewport rect of the trigger the bubble should anchor to. Null when the
   *  trigger has no element (e.g. the tray item); the bubble then settles at
   *  the top-right of the content area. */
  anchor: AnchorRect | null;
  /** Optional live selector for a persistent trigger (the list header button),
   *  so the arrow keeps tracking it across window resizes. */
  anchorSelector?: string;
  /** Viewport rect of the pane the trigger belongs to (list column or
   *  sidebar). The bubble stays inside it so it never covers the reader. */
  boundary: AnchorRect | null;
  /** Optional live selector for that pane. */
  boundarySelector?: string;
}

/** Snapshot an element's on-screen rect at request time. The trigger can be a
 *  transient surface that is gone by the time the bubble renders, so callers
 *  capture a plain rect rather than handing over a live node. Returns null for
 *  a missing, detached or zero-sized element. */
export function anchorRectFromElement(
  el: AnchorSource | null | undefined,
): AnchorRect | null {
  if (!el) return null;
  const r = el.getBoundingClientRect();
  if (
    ![r.left, r.top, r.right, r.bottom, r.width, r.height].every((n) =>
      Number.isFinite(n),
    )
  ) {
    return null;
  }
  if (r.width <= 0 && r.height <= 0) return null;
  return {
    left: r.left,
    top: r.top,
    right: r.right,
    bottom: r.bottom,
    width: r.width,
    height: r.height,
  };
}

/** localStorage key for the confirmation switch (managed via the UI store). */
export const CONFIRM_MARK_ALL_READ_KEY = "pref.confirmMarkAllRead";

/**
 * Whether to ask for a second confirmation before a bulk mark-as-read.
 *
 * Defaults to true. Only an explicit persisted "0" disables it, so a missing,
 * empty or corrupt value can never silently bypass the confirmation.
 */
export function parseConfirmMarkAllRead(raw: string | null | undefined): boolean {
  return raw !== "0";
}

/** Build the request for marking the current article-list selection as read. */
export function listMarkAllReadRequest(
  query: ArticleQuery,
  queryLabel: string,
  translate: (key: string) => string,
): MarkAllReadRequest {
  // Smart views are re-translated live; feed/folder/tag names keep the label
  // they were selected with (mirrors the list header logic).
  const scope =
    query.kind === "feed" || query.kind === "folder" || query.kind === "tag"
      ? queryLabel
      : translate(`smart.${query.kind}`);
  return { query, scope };
}

/** Build the backend query for a sidebar feed/folder context-menu entry. */
export function scopedMarkAllReadRequest(
  kind: "feed" | "folder",
  id: number,
  scope: string,
): MarkAllReadRequest {
  return { query: { kind, value: id }, scope };
}

/** The tray item clears every unread article — not just the open list. */
export function trayMarkAllReadRequest(
  translate: (key: string) => string,
): MarkAllReadRequest {
  return { query: { kind: "all" }, scope: translate("smart.all") };
}
