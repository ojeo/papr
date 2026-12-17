import { describe, expect, it } from "vitest";
import type { ArticleSummary } from "../types";
import {
  articlePageItems,
  patchArticleInPage,
  patchArticlesInPage,
} from "./articlePages";

function article(id: number, over: Partial<ArticleSummary> = {}): ArticleSummary {
  return {
    id,
    feedId: 1,
    feedTitle: "Feed",
    sourceType: "rss",
    title: `Article ${id}`,
    author: null,
    snippet: null,
    imageUrl: null,
    url: null,
    publishedAt: null,
    isRead: false,
    isStarred: false,
    readLater: false,
    ...over,
  };
}

describe("article list page helpers", () => {
  it("reads rows from both the watermarked page and legacy array shapes", () => {
    const rows = [article(1), article(2)];
    expect(articlePageItems({ articles: rows, watermark: 42 })).toBe(rows);
    expect(articlePageItems(rows)).toBe(rows);
  });

  it("patches one row in a watermarked page without dropping its watermark", () => {
    const page = { articles: [article(1), article(2)], watermark: 42 };
    const patched = patchArticleInPage(page, 2, { isRead: true, isStarred: true });
    expect(patched).toEqual({
      watermark: 42,
      articles: [
        page.articles[0],
        { ...page.articles[1], isRead: true, isStarred: true },
      ],
    });
    expect(page.articles[1].isRead).toBe(false);
    expect(page.articles[1].isStarred).toBe(false);
  });

  it("keeps supporting a plain array page for search caches", () => {
    const page = [article(1), article(2)];
    const patched = patchArticleInPage(page, 1, { readLater: true });
    expect(Array.isArray(patched)).toBe(true);
    expect(patched[0].readLater).toBe(true);
    expect(patched[1]).toBe(page[1]);
  });

  it("bulk-patches rows in place without removing them from an unread-only view", () => {
    const page = { articles: [article(1), article(2), article(3)], watermark: 9 };
    const patched = patchArticlesInPage(page, new Set([1, 3]), { isRead: true });
    expect(patched).toMatchObject({ watermark: 9 });
    expect(patched.articles.map((a) => a.id)).toEqual([1, 2, 3]);
    expect(patched.articles.map((a) => a.isRead)).toEqual([true, false, true]);
    // Undo the optimistic state (as a cache refresh eventually would) so the
    // test also documents that the original page is untouched.
    expect(page.articles.map((a) => a.isRead)).toEqual([false, false, false]);
  });
});
