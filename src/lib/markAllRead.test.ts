// Unit tests for the bulk mark-read request model and confirmation switch.
// `markAllRead.ts` is pure and DOM-free, so it runs in the node test environment.

import { describe, expect, it } from "vitest";
import {
  anchorRectFromElement,
  listMarkAllReadRequest,
  parseConfirmMarkAllRead,
  scopedMarkAllReadRequest,
  trayMarkAllReadRequest,
  type AnchorRect,
} from "./markAllRead";

const dict: Record<string, string> = {
  "smart.all": "All articles",
  "smart.unread": "Unread",
  "smart.starred": "Starred",
  "smart.readLater": "Read later",
};
const translate = (key: string) => dict[key] ?? key;

const rect = (left: number, top: number, width: number, height: number): AnchorRect => ({
  left,
  top,
  right: left + width,
  bottom: top + height,
  width,
  height,
});

describe("anchorRectFromElement", () => {
  it("snapshots the element rect into a plain object", () => {
    expect(
      anchorRectFromElement({ getBoundingClientRect: () => rect(100, 20, 80, 24) }),
    ).toEqual({ left: 100, top: 20, right: 180, bottom: 44, width: 80, height: 24 });
  });

  it("returns null for a missing, collapsed or non-finite element", () => {
    expect(anchorRectFromElement(null)).toBeNull();
    expect(anchorRectFromElement(undefined)).toBeNull();
    expect(
      anchorRectFromElement({ getBoundingClientRect: () => rect(0, 0, 0, 0) }),
    ).toBeNull();
    expect(
      anchorRectFromElement({
        getBoundingClientRect: () => ({
          left: NaN,
          top: 0,
          right: NaN,
          bottom: 10,
          width: NaN,
          height: 10,
        }),
      }),
    ).toBeNull();
  });
});

describe("parseConfirmMarkAllRead", () => {
  it("defaults to on when nothing is stored", () => {
    expect(parseConfirmMarkAllRead(null)).toBe(true);
    expect(parseConfirmMarkAllRead(undefined)).toBe(true);
    expect(parseConfirmMarkAllRead("")).toBe(true);
  });

  it("only switches off for an explicit stored 0", () => {
    expect(parseConfirmMarkAllRead("0")).toBe(false);
    expect(parseConfirmMarkAllRead("1")).toBe(true);
    expect(parseConfirmMarkAllRead("false")).toBe(true);
    expect(parseConfirmMarkAllRead("corrupt")).toBe(true);
  });
});

describe("listMarkAllReadRequest", () => {
  it("re-translates smart view names", () => {
    for (const kind of ["all", "unread", "starred", "readLater"] as const) {
      const req = listMarkAllReadRequest({ kind }, "stale label", translate);
      expect(req.query).toEqual({ kind });
      expect(req.scope).toBe(dict[`smart.${kind}`]);
    }
  });

  it("keeps the feed / folder / tag name as the scope", () => {
    expect(listMarkAllReadRequest({ kind: "feed", value: 7 }, "My Feed", translate)).toEqual({
      query: { kind: "feed", value: 7 },
      scope: "My Feed",
    });
    expect(listMarkAllReadRequest({ kind: "folder", value: 3 }, "News", translate)).toEqual({
      query: { kind: "folder", value: 3 },
      scope: "News",
    });
    expect(listMarkAllReadRequest({ kind: "tag", value: 2 }, "Tech", translate)).toEqual({
      query: { kind: "tag", value: 2 },
      scope: "Tech",
    });
  });
});

describe("scopedMarkAllReadRequest", () => {
  it("targets the feed or folder from the sidebar menu", () => {
    expect(scopedMarkAllReadRequest("feed", 12, "Feed A")).toEqual({
      query: { kind: "feed", value: 12 },
      scope: "Feed A",
    });
    expect(scopedMarkAllReadRequest("folder", 4, "Folder B")).toEqual({
      query: { kind: "folder", value: 4 },
      scope: "Folder B",
    });
  });
});

describe("trayMarkAllReadRequest", () => {
  it("clears every article and labels the confirmation with the all-articles scope", () => {
    expect(trayMarkAllReadRequest(translate)).toEqual({
      query: { kind: "all" },
      scope: "All articles",
    });
  });
});
