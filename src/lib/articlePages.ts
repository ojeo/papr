// Shared readers/patchers for cached article-list pages.
//
// The browse query now returns `{ articles, watermark }` per page so relative
// mark-read actions can be bounded to a stable snapshot. Older/flat caches
// (searches and persisted query state) still hold plain arrays, so every cache
// consumer goes through these helpers instead of assuming either shape.

import type { ArticleListPage, ArticleSummary } from "../types";

export type ArticlePage = ArticleSummary[] | ArticleListPage;
export type ArticleStatePatch = Partial<
  Pick<ArticleSummary, "isRead" | "isStarred" | "readLater">
>;

export function articlePageItems(page: ArticlePage): ArticleSummary[] {
  return Array.isArray(page) ? page : page.articles;
}

/** Optimistically patch one article while preserving a page's watermark. */
export function patchArticleInPage(
  page: ArticlePage,
  id: number,
  patch: ArticleStatePatch,
): ArticlePage {
  return patchArticlesInPage(page, new Set([id]), patch);
}

/** Optimistically patch a set of articles while preserving each page's
 *  watermark. Used by bulk read actions so loaded rows update in place and are
 *  not pulled out of the list by a refetch. */
export function patchArticlesInPage(
  page: ArticlePage,
  ids: ReadonlySet<number>,
  patch: ArticleStatePatch,
): ArticlePage {
  const apply = (list: ArticleSummary[]) =>
    list.map((article) =>
      ids.has(article.id) ? { ...article, ...patch } : article,
    );
  if (Array.isArray(page)) return apply(page);
  return { ...page, articles: apply(page.articles) };
}
