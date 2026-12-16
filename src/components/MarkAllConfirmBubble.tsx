import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { useUi } from "../store";
import {
  anchorRectFromElement,
  type AnchorRect,
  type MarkAllConfirmRequest,
} from "../lib/markAllRead";
import {
  bubbleWidth,
  isRectVisible,
  placeBubble,
} from "../lib/confirmBubble";
import Icon from "./Icon";

interface Props {
  request: MarkAllConfirmRequest;
  onConfirm: () => void;
  onDismiss: () => void;
}

interface Geometry {
  vw: number;
  vh: number;
  boundary: AnchorRect | null;
  fallbackArea: AnchorRect | null;
}

function sameRect(a: AnchorRect | null, b: AnchorRect | null): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return (
    a.left === b.left &&
    a.top === b.top &&
    a.right === b.right &&
    a.bottom === b.bottom &&
    a.width === b.width &&
    a.height === b.height
  );
}

/** True when the element is the one actually hit at its own centre (not
 *  covered by a focus-mode overlay, menu, or modal backdrop). */
function isExposed(el: HTMLElement, r: AnchorRect): boolean {
  if (typeof document.elementFromPoint !== "function") return true;
  const x = Math.min(Math.max(r.left + r.width / 2, 0), window.innerWidth - 1);
  const y = Math.min(Math.max(r.top + r.height / 2, 0), window.innerHeight - 1);
  const hit = document.elementFromPoint(x, y);
  return !!hit && el.contains(hit);
}

/** Live lookup of the trigger the bubble should point at. Returns null when
 *  the trigger is hidden (focus mode), covered, or absent — the caller then
 *  uses the content-area fallback. Transient triggers (context-menu items)
 *  contribute a rect snapshot with no selector. */
function liveAnchor(
  request: MarkAllConfirmRequest,
  focusMode: boolean,
): AnchorRect | null {
  if (focusMode) return null;
  const vw = typeof window !== "undefined" ? window.innerWidth : 0;
  const vh = typeof window !== "undefined" ? window.innerHeight : 0;
  if (request.anchorSelector) {
    const el = document.querySelector<HTMLElement>(request.anchorSelector);
    const r = anchorRectFromElement(el);
    if (!el || !r) return null;
    if (!isRectVisible(r, vw, vh) || !isExposed(el, r)) return null;
    return r;
  }
  if (request.anchor && isRectVisible(request.anchor, vw, vh)) return request.anchor;
  return null;
}

/**
 * Non-modal, anchored second-confirmation bubble for bulk mark-all-read.
 *
 * Deliberately NOT a dialog: there is no full-screen backdrop, no dimming or
 * blur and no focus trap. It floats beside the trigger that asked for
 * confirmation (the list header button, the clicked sidebar menu item, or the
 * top-right of the reading pane for keyboard/tray requests) and points at it
 * with an arrow, while the rest of the window stays crisp and interactive.
 * Clicking anywhere else only closes the bubble — it never swallows the click.
 */
export default function MarkAllConfirmBubble({
  request,
  onConfirm,
  onDismiss,
}: Props) {
  const { t } = useTranslation();
  const focusMode = useUi((s) => s.focusMode);
  const ref = useRef<HTMLDivElement>(null);
  const cancelRef = useRef<HTMLButtonElement>(null);
  const [size, setSize] = useState({ width: 0, height: 0 });
  const [geom, setGeom] = useState<Geometry>(() => ({
    vw: typeof window !== "undefined" ? window.innerWidth : 0,
    vh: typeof window !== "undefined" ? window.innerHeight : 0,
    boundary: null,
    fallbackArea: null,
  }));

  const measure = useCallback(() => {
    if (typeof window === "undefined") return;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    let boundary: AnchorRect | null = null;
    // Prefer the live pane (it tracks resize handles); fall back to the
    // snapshot the trigger reported.
    if (request.boundarySelector) {
      boundary = anchorRectFromElement(
        document.querySelector<HTMLElement>(request.boundarySelector),
      );
    }
    if (!boundary) boundary = request.boundary;
    // Off-screen boundary (collapsed pane) -> viewport only.
    if (boundary && (boundary.right <= 0 || boundary.left >= vw)) boundary = null;

    // With no visible trigger, settle at the top-right of the reading pane:
    // it is always the widest visible pane, including in focus mode.
    let fallbackArea: AnchorRect | null = null;
    const content = document.querySelector<HTMLElement>(".window > .reader");
    const r = anchorRectFromElement(content);
    if (r) {
      // Drop below the reader toolbar so the fallback bubble never covers its
      // buttons (or the macOS drag strip on that same edge).
      const bar = content!.querySelector<HTMLElement>(".reader-toolbar");
      const barBottom = bar ? anchorRectFromElement(bar)?.bottom ?? r.top : r.top;
      fallbackArea = { ...r, top: Math.min(Math.max(barBottom, r.top), r.bottom) };
    }

    setGeom((prev) => {
      if (
        prev.vw === vw &&
        prev.vh === vh &&
        sameRect(prev.boundary, boundary) &&
        sameRect(prev.fallbackArea, fallbackArea)
      ) {
        return prev;
      }
      return { vw, vh, boundary, fallbackArea };
    });
  }, [request.boundary, request.boundarySelector]);

  // Measure the rendered bubble whenever it opens or its content changes.
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const sync = () => {
      const r = el.getBoundingClientRect();
      const width = Math.ceil(r.width);
      const height = Math.ceil(r.height);
      setSize((prev) =>
        prev.width === width && prev.height === height ? prev : { width, height },
      );
    };
    sync();
    const ro = new ResizeObserver(sync);
    ro.observe(el);
    return () => ro.disconnect();
  }, [request]);

  // Track window resize and pane resize while the bubble is open. A transient
  // anchor (sidebar menu item snapshot) cannot follow its row, so scrolling
  // dismisses instead of leaving the arrow pointing at moved content.
  useEffect(() => {
    measure();
    window.addEventListener("resize", measure);
    const onScroll = () => {
      if (request.anchorSelector) measure();
      else onDismiss();
    };
    window.addEventListener("scroll", onScroll, true);
    const ro = new ResizeObserver(measure);
    const boundaryEl = request.boundarySelector
      ? document.querySelector(request.boundarySelector)
      : null;
    if (boundaryEl) ro.observe(boundaryEl);
    return () => {
      window.removeEventListener("resize", measure);
      window.removeEventListener("scroll", onScroll, true);
      ro.disconnect();
    };
  }, [measure, onDismiss, request.anchorSelector, request.boundarySelector]);

  // Dismiss on Escape, on a pointer press anywhere outside the bubble, or when
  // Tab moves focus out of it. Outside presses are NOT swallowed, so whatever
  // the user clicked keeps working: the bubble simply gets out of the way.
  // The trigger that raised the bubble is exempt from the outside-press and
  // focus-out paths: pressing it again is a toggle/re-anchor handled by its
  // own onClick, and a context-menu click must not dismiss it on the same
  // gesture.
  useEffect(() => {
    const onDown = (e: MouseEvent) => {
      const el = ref.current;
      if (!el || !(e.target instanceof Node)) return;
      if (el.contains(e.target)) return;
      if (request.anchorSelector) {
        const live = document.querySelector<HTMLElement>(request.anchorSelector);
        if (live && live.contains(e.target)) return;
      }
      onDismiss();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "Escape" || e.defaultPrevented) return;
      // Escape pressed while another modal/popover sits on top belongs to that
      // surface, not to this bubble.
      if (document.querySelector(".modal-backdrop, .settings-backdrop, .cp-backdrop, .ctx-menu")) {
        return;
      }
      e.preventDefault();
      e.stopPropagation();
      onDismiss();
    };
    const onFocusIn = (e: FocusEvent) => {
      const el = ref.current;
      if (!el) return;
      const next = e.target instanceof Node ? e.target : null;
      if (!next || el.contains(next)) return;
      if (request.anchorSelector && next instanceof Element) {
        if (next.closest(request.anchorSelector)) return;
      }
      onDismiss();
    };
    // Deferred one tick so the click/context-menu gesture that opened the
    // bubble does not immediately register as an outside press.
    const timer = window.setTimeout(() => {
      document.addEventListener("mousedown", onDown, true);
      window.addEventListener("keydown", onKey, true);
      document.addEventListener("focusin", onFocusIn, true);
    }, 0);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener("mousedown", onDown, true);
      window.removeEventListener("keydown", onKey, true);
      document.removeEventListener("focusin", onFocusIn, true);
    };
  }, [onDismiss, request.anchorSelector]);

  const anchorNow = liveAnchor(request, focusMode);
  // A pane boundary only makes sense while its trigger is actually visible.
  const boundaryNow = anchorNow ? geom.boundary : null;
  const width = geom.vw > 0 ? bubbleWidth(geom.vw, boundaryNow) : 320;
  const placed =
    geom.vw > 0 && size.width > 0
      ? placeBubble({
          anchor: anchorNow,
          boundary: boundaryNow,
          height: size.height,
          viewportWidth: geom.vw,
          viewportHeight: geom.vh,
          fallbackArea: geom.fallbackArea ?? undefined,
        })
      : null;
  const ready = placed !== null;

  // Keyboard reachability without a focus trap: put focus on the safe action
  // (Cancel) once the bubble is placed. Tab still moves freely through the
  // rest of the app, and leaving dismisses the bubble.
  useEffect(() => {
    if (!ready) return;
    cancelRef.current?.focus({ preventScroll: true });
  }, [ready, request]);

  // When the bubble has to use the reading-pane fallback (e.g. ⇧A / tray in
  // focus mode), publish its height so Reader can keep the native original-
  // page webview below it. The native webview paints above the DOM, so without
  // this reserved strip it would cover the bubble in web view.
  const fallbackSpace =
    ready && placed?.side === "none" ? Math.ceil(size.height) + 16 : 0;
  useEffect(() => {
    if (!fallbackSpace) return;
    const root = document.documentElement.style;
    root.setProperty("--confirm-bubble-space", `${fallbackSpace}px`);
    return () => {
      root.removeProperty("--confirm-bubble-space");
    };
  }, [fallbackSpace]);

  return (
    <div
      ref={ref}
      className="confirm-bubble"
      role="region"
      aria-label={t("markAllReadConfirm.title")}
      style={{
        width,
        // Hidden until measured/placed so it never flashes at the top-left.
        visibility: placed ? "visible" : "hidden",
        left: placed?.left ?? -9999,
        top: placed?.top ?? -9999,
      }}
    >
      {placed && placed.side !== "none" && (
        <span
          className={`confirm-bubble-arrow ${placed.side}`}
          style={{ left: placed.arrowLeft - 6 }}
          aria-hidden="true"
        />
      )}
      <div className="confirm-bubble-head">
        <span className="confirm-bubble-icon" aria-hidden="true">
          <Icon name="check-all" size={14} />
        </span>
        <span className="confirm-bubble-title" role="status">
          {t("markAllReadConfirm.title")}
        </span>
        <button
          type="button"
          className="confirm-bubble-close"
          aria-label={t("markAllReadConfirm.close")}
          title={t("markAllReadConfirm.close")}
          onClick={onDismiss}
        >
          <Icon name="x" size={13} />
        </button>
      </div>
      <p className="confirm-bubble-desc">
        {t("markAllReadConfirm.message", { scope: request.scope })}
      </p>
      <div className="confirm-bubble-actions">
        <button ref={cancelRef} type="button" className="s-btn" onClick={onDismiss}>
          {t("common.cancel")}
        </button>
        <button type="button" className="s-btn primary" onClick={onConfirm}>
          {t("markAllReadConfirm.confirm")}
        </button>
      </div>
    </div>
  );
}
