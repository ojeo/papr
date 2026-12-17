// Single entry point for the bulk "mark all as read" action.
//
// Every trigger (list header, shortcut, command palette, sidebar menus and the
// tray-forwarded request) builds a MarkAllReadRequest and hands it here. The
// hook decides — from the live preference — whether to show the anchored,
// non-modal confirmation bubble or to apply the change immediately.

import { useCallback, useMemo, useRef } from "react";
import { useTranslation } from "react-i18next";
import * as api from "../api";
import { useUi } from "../store";
import { reportError, toast } from "../toast";
import type { RelativeMarkReadRequest } from "../types";
import {
  anchorRectFromElement,
  type AnchorRect,
  type MarkAllConfirmRequest,
  type MarkAllReadRequest,
} from "../lib/markAllRead";
import { useArticleActions } from "./articleActions";

/** The DOM anchor a trigger wants the confirmation bubble to point at. */
export interface ConfirmAnchor {
  /** Element (or captured rect) that is the origin of the request. */
  target?: Element | AnchorRect | null;
  /** Live selector for a persistent trigger, if it has a stable one. */
  targetSelector?: string;
  /** Pane the bubble should stay inside (the list column or sidebar). */
  boundary?: Element | null;
  /** Live selector for that pane. */
  boundarySelector?: string;
}

/** Normalise an Element | AnchorRect | null into a plain snapshot rect. */
function toRect(v: Element | AnchorRect | null): AnchorRect | null {
  if (!v) return null;
  if (typeof (v as Element).getBoundingClientRect === "function") {
    return anchorRectFromElement(v as Element);
  }
  return anchorRectFromElement({ getBoundingClientRect: () => v as AnchorRect });
}

export function useMarkAllRead() {
  const { t } = useTranslation();
  const actions = useArticleActions(toast.error);
  // Latest values, read only when an action actually runs — keeps `request`/
  // `run` referentially stable so long-lived event listeners (global keys,
  // the tray event) do not re-subscribe on every render.
  const actionsRef = useRef(actions);
  actionsRef.current = actions;
  const tRef = useRef(t);
  tRef.current = t;

  /** Apply the bulk read state now and refresh everything it can affect. */
  const run = useCallback(async (request: MarkAllReadRequest) => {
    try {
      const result = await api.markAllRead(request.query);
      actionsRef.current.applyReadResult(result.ids);
      const tr = tRef.current;
      toast.show(
        result.count > 0
          ? tr("articleList.markedReadToast", { count: result.count })
          : tr("articleList.nothingToMark"),
      );
    } catch (e) {
      reportError(e);
    }
  }, []);

  /** Mark only the snapshot-bounded articles above/below an anchor. Unlike the
   *  view-wide action this is not gated by `confirmMarkAllRead`: the user has
   *  already chosen a precise side of one article from its context menu. */
  const runRelative = useCallback(async (request: RelativeMarkReadRequest) => {
    try {
      const result = await api.markRelativeRead(request);
      actionsRef.current.applyReadResult(result.ids);
      const tr = tRef.current;
      toast.show(
        result.count > 0
          ? tr("articleList.markedReadToast", { count: result.count })
          : tr("articleList.nothingToMark"),
      );
    } catch (e) {
      reportError(e);
    }
  }, []);

  /** Ask first when the preference is on; otherwise mark immediately. */
  const request = useCallback(
    (req: MarkAllReadRequest, anchor?: ConfirmAnchor) => {
      const st = useUi.getState();
      if (st.prefs.confirmMarkAllRead) {
        const pending: MarkAllConfirmRequest = {
          ...req,
          anchor: toRect(anchor?.target ?? null),
          anchorSelector: anchor?.targetSelector,
          boundary: toRect(anchor?.boundary ?? null),
          boundarySelector: anchor?.boundarySelector,
        };
        st.requestMarkAllConfirm(pending);
        return;
      }
      void run(req);
    },
    [run],
  );

  return useMemo(
    () => ({ request, run, runRelative }),
    [request, run, runRelative],
  );
}
