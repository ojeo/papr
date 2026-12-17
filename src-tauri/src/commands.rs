//! Tauri command surface — the typed IPC boundary the React frontend calls.
//! All SQL is delegated to `db`; commands only orchestrate.

use crate::ai::{self, AiConfig, AiEvent};
use crate::db::{self};
use crate::error::{AppError, AppResult};
use crate::extraction;
use crate::ingestion::discovery::{self, DiscoveryResult};
use crate::ingestion::newsletter::{self, NewsletterConfig};
use crate::ingestion::sources::{self, Normalized};
use crate::ingestion::{fetch, parse};
use crate::models::*;
use crate::scheduler;
use crate::opml;
use crate::sanitize;
use crate::state::AppState;
use crate::translate;
use papr_core::miniflux_rest;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tauri::{ipc::Channel, AppHandle, Emitter, Manager, State};
use tauri_plugin_dialog::DialogExt;
use url::Url;

// ─────────────────────────── native chrome ───────────────────────────

/// Repaint the native window + webview backing to `(r, g, b)` so a live resize
/// never flashes a mismatched strip at the dragged edge. macOS-only effect (see
/// `backing::apply`, which pins drawsBackground / underPageBackgroundColor /
/// NSWindow); a harmless no-op elsewhere. Called from the frontend on every
/// theme change, alongside Tauri's cross-platform `setBackgroundColor`.
#[tauri::command]
pub fn set_native_backing(window: tauri::WebviewWindow, r: u8, g: u8, b: u8) {
    crate::backing::apply(&window, r, g, b);
}

// ─────────────────────────── folders ───────────────────────────

#[tauri::command]
pub async fn list_folders(state: State<'_, AppState>) -> AppResult<Vec<Folder>> {
    let conn = state.read().await;
    db::list_folders(&conn)
}

#[tauri::command]
pub async fn create_folder(state: State<'_, AppState>, name: String) -> AppResult<i64> {
    let conn = state.db.lock().await;
    db::create_folder(&conn, &name)
}

#[tauri::command]
pub async fn rename_folder(state: State<'_, AppState>, id: i64, name: String) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::rename_folder(&conn, id, &name)
}

#[tauri::command]
pub async fn delete_folder(state: State<'_, AppState>, id: i64) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_folder(&conn, id)
}

// ─────────────────────────── feeds ───────────────────────────

#[tauri::command]
pub async fn list_feeds(state: State<'_, AppState>) -> AppResult<Vec<Feed>> {
    let conn = state.read().await;
    db::list_feeds(&conn)
}

/// Subscribe to a feed. Accepts either a feed URL or a website URL (in which
/// case we auto-discover the feed). Also recognizes multi-source URLs —
/// YouTube channels, subreddits, Mastodon profiles — and rewrites them to the
/// real feed URL first (feature F5). Fetches once so the feed is immediately
/// populated, then returns the stored feed.
#[tauri::command]
pub async fn add_feed(
    state: State<'_, AppState>,
    url: String,
    folder_id: Option<i64>,
) -> AppResult<Feed> {
    let client = state.http();

    // Step 0a: expand an `rsshub://route` short link into a normal feed URL on
    // the configured RSSHub instance (default: the public rsshub.app). The
    // expansion is a plain HTTP feed URL, so the rest of the pipeline handles
    // it with no further special-casing. Only touch the DB when it's actually
    // an rsshub link, so the common case pays nothing.
    let url = if url.trim().get(..9).is_some_and(|s| s.eq_ignore_ascii_case("rsshub://")) {
        let instance = {
            let conn = state.db.lock().await;
            db::get_setting(&conn, "rsshub_instance")?
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| sources::DEFAULT_RSSHUB_INSTANCE.to_string())
        };
        sources::expand_rsshub(&url, &instance).unwrap_or(url)
    } else {
        url
    };

    // Step 0: multi-source normalization. If the pasted URL is a known
    // special source, rewrite it to its real feed URL. A YouTube vanity URL
    // needs the channel page fetched to learn its channel id; that single
    // network call lives here (the extraction logic itself is pure).
    let (effective_url, forced_type): (String, Option<SourceType>) =
        match sources::normalize_source(&url) {
            Normalized::Feed { url, source_type } => (url, Some(source_type)),
            Normalized::NeedsYoutubeResolution { page_url } => {
                let (page_bytes, ct, _) = fetch::get(&client, &page_url).await?;
                let html = fetch::decode_html(&page_bytes, ct.as_deref());
                let channel_id = sources::extract_channel_id(&html)
                    .ok_or_else(|| AppError::code("youtubeChannelNotFound"))?;
                (
                    sources::youtube_feed_url(&channel_id),
                    Some(SourceType::Youtube),
                )
            }
            Normalized::Untouched => (url.clone(), None),
        };

    // Step 1: fetch whatever the user gave us (or the normalized feed URL).
    let (bytes, ct, final_url) = fetch::get(&client, &effective_url).await?;

    // Step 2: if it is a feed use it directly, otherwise discover one.
    let (feed_url, feed_bytes) = if parse::looks_like_feed(&bytes) {
        (final_url, bytes)
    } else {
        let html = fetch::decode_html(&bytes, ct.as_deref());
        let candidates = parse::discover_feeds(&html, &final_url);
        let candidate = candidates
            .into_iter()
            .next()
            .ok_or_else(|| AppError::code("noFeedFound"))?;
        let (fb, _, _) = fetch::get(&client, &candidate).await?;
        (candidate, fb)
    };

    // Step 3: parse and classify. A normalization step that already pinned a
    // source type (YouTube / Reddit / Mastodon) wins over heuristic detection.
    let parsed = parse::parse_feed(&feed_bytes, &feed_url)?;
    let source_type = match forced_type {
        Some(t) => t,
        None => parse::refine_source_type(
            parse::detect_source_type(&feed_url),
            &parsed,
            &feed_url,
        ),
    };

    let title = parsed
        .title
        .clone()
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| feed_url.clone());
    let favicon = parsed.icon.clone().or_else(|| {
        parsed
            .site_url
            .as_deref()
            .and_then(|s| Url::parse(s).ok())
            .and_then(|u| u.host_str().map(String::from))
            .map(|h| format!("https://www.google.com/s2/favicons?domain={h}&sz=64"))
    });

    // Step 4: persist.
    let conn = state.db.lock().await;
    if db::find_feed_by_url(&conn, &feed_url)?.is_some() {
        return Err(AppError::code("alreadySubscribed"));
    }
    let feed_id = db::insert_feed(
        &conn,
        &feed_url,
        parsed.site_url.as_deref(),
        &title,
        parsed.description.as_deref(),
        source_type,
        folder_id,
    )?;
    if let Some(fav) = &favicon {
        db::update_feed_meta(&conn, feed_id, None, None, None, Some(fav))?;
    }
    let dedup = db::setting_flag(&conn, "dedup_enabled", false);
    let rules = db::active_rules(&conn).unwrap_or_default();
    for article in &parsed.articles {
        db::upsert_article(&conn, feed_id, article, dedup, &rules)?;
    }
    // Record that the feed was just fetched. `add_feed` fetches the document
    // here in step 1/2, so without this `last_fetched_at` would stay NULL —
    // the feed would wrongly read as "never refreshed" until the next
    // scheduler tick, and the tick would also re-fetch it in full a moment
    // after this add. (The conditional-GET revalidators are not captured —
    // `fetch::get` does not surface ETag / Last-Modified — so the next poll
    // does one full GET before it can store them; that is a single missed
    // optimisation, not incorrect behaviour, and many feeds send no ETag at
    // all.)
    let _ = db::touch_feed(&conn, feed_id);
    let last_fetched_at = db::feed_last_fetched(&conn, feed_id).ok().flatten();
    // Count actual unread rows rather than tallying insertions: keeps the
    // returned `unread_count` aligned with the sidebar's `list_feeds` count
    // regardless of how filter rules pre-set article state.
    let unread = db::count_feed_unread(&conn, feed_id)?;
    drop(conn);

    Ok(Feed {
        id: feed_id,
        feed_url,
        site_url: parsed.site_url,
        title,
        description: parsed.description,
        favicon_url: favicon,
        folder_id,
        source_type: source_type.as_str().to_string(),
        last_fetched_at,
        fetch_error: None,
        unread_count: unread,
        refresh_interval_min: None,
        auto_translate: false,
        open_mode: None,
    })
}

/// Feed discovery (feature F6). Searches the bundled curated directory for
/// entries matching `query`, scoped to `lang` (the user's UI language) so the
/// recommendations are in a language they read. When `query` looks like a URL
/// or bare domain we ALSO fetch that page and run `parse::discover_feeds` over
/// it, so the same box doubles as smart URL handling. Live page-scrape results
/// are returned first (most specific to what the user typed), then the
/// directory matches.
///
/// A failed page fetch is non-fatal — the directory results are still
/// returned — so a typo or an offline site does not break discovery.
#[tauri::command]
pub async fn search_feed_directory(
    state: State<'_, AppState>,
    query: String,
    lang: String,
) -> AppResult<Vec<DiscoveryResult>> {
    let mut results: Vec<DiscoveryResult> = Vec::new();

    // Live page scrape — only when the query genuinely looks like a URL.
    if discovery::looks_like_url(&query) {
        let target = discovery::normalize_query_url(&query);
        let client = state.http();
        if let Ok((bytes, ct, final_url)) = fetch::get(&client, &target).await {
            if parse::looks_like_feed(&bytes) {
                // The pasted URL is itself a feed — surface it directly.
                let title = parse::parse_feed(&bytes, &final_url)
                    .ok()
                    .and_then(|p| p.title);
                results.push(DiscoveryResult::from_scrape(final_url, title));
            } else {
                let html = fetch::decode_html(&bytes, ct.as_deref());
                for feed_url in parse::discover_feeds(&html, &final_url) {
                    results.push(DiscoveryResult::from_scrape(feed_url, None));
                }
            }
        }
    }

    // Curated directory matches (deduplicated against the scrape results),
    // scoped to the user's UI language so the recommendations read natively.
    for hit in discovery::search_directory(&query, &lang) {
        if !results.iter().any(|r| r.feed_url == hit.feed_url) {
            results.push(hit);
        }
    }
    Ok(results)
}

#[tauri::command]
pub async fn delete_feed(state: State<'_, AppState>, id: i64) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_feed(&conn, id)
}

#[tauri::command]
pub async fn move_feed(
    state: State<'_, AppState>,
    id: i64,
    folder_id: Option<i64>,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::move_feed(&conn, id, folder_id)
}

/// Set a feed's per-feed refresh interval. `None` reverts it to the global
/// interval; `Some(525600)` (the "off" sentinel) opts the feed out of
/// automatic refresh. The change is honoured on the scheduler's next tick.
#[tauri::command]
pub async fn set_feed_refresh_interval(
    state: State<'_, AppState>,
    id: i64,
    minutes: Option<i64>,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_feed_refresh_interval(&conn, id, minutes)
}

/// Toggle a feed's auto-translate flag. When on, opening any article from this
/// feed automatically translates it into the configured target language.
#[tauri::command]
pub async fn set_feed_auto_translate(
    state: State<'_, AppState>,
    id: i64,
    enabled: bool,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_feed_auto_translate(&conn, id, enabled)
}

/// Set a feed's per-feed open mode — how its articles open in the reader pane.
/// `None` reverts the feed to the default behaviour (reader view, honouring
/// the global auto-extract preference).
#[tauri::command]
pub async fn set_feed_open_mode(
    state: State<'_, AppState>,
    id: i64,
    mode: Option<String>,
) -> AppResult<()> {
    if let Some(m) = mode.as_deref() {
        if !matches!(m, "reader" | "extracted" | "web") {
            return Err(AppError::other(format!("unknown open mode: {m}")));
        }
    }
    let conn = state.db.lock().await;
    db::set_feed_open_mode(&conn, id, mode.as_deref())
}

#[tauri::command]
pub async fn rename_feed(state: State<'_, AppState>, id: i64, title: String) -> AppResult<()> {
    // `db::rename_feed` trims and rejects an empty title — the one chokepoint.
    let conn = state.db.lock().await;
    db::rename_feed(&conn, id, &title)
}

/// Refresh every feed, streaming progress to the frontend over `on_progress`.
#[tauri::command]
pub async fn refresh_feeds(
    app: AppHandle,
    on_progress: Channel<RefreshProgress>,
    feed_id: Option<i64>,
    folder_id: Option<i64>,
) -> AppResult<usize> {
    // A single feed wins over a folder when both are passed; with neither, this
    // is the whole-library manual refresh. Route REST-owned sources by persisted
    // ownership instead of letting the local RSS pipeline ignore them.
    let scope = match (feed_id, folder_id) {
        (Some(id), _) => scheduler::RefreshScope::Feed(id),
        (_, Some(id)) => scheduler::RefreshScope::Folder(id),
        _ => scheduler::RefreshScope::All,
    };
    let rest_result = crate::scheduler::refresh_rest_for_scope(&app, scope).await;
    let local_result = scheduler::refresh_all(&app, Some(on_progress), false, scope).await;
    let local_n = local_result?;
    let rest_n = rest_result?;
    Ok(local_n + rest_n)
}

// ─────────────────────────── articles ───────────────────────────

#[tauri::command]
pub async fn list_articles(
    state: State<'_, AppState>,
    query: ArticleQuery,
    unread_only: bool,
    search: Option<String>,
    oldest_first: bool,
    limit: i64,
    offset: i64,
) -> AppResult<Vec<ArticleSummary>> {
    let conn = state.read().await;
    db::list_articles(
        &conn,
        &query,
        unread_only,
        search.as_deref(),
        oldest_first,
        limit,
        offset,
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArticleListPage {
    articles: Vec<ArticleSummary>,
    /// `MAX(articles.id)` at the same consistent read snapshot as `articles`.
    /// The frontend stores this with a relative-read menu so a refresh that
    /// inserts rows while the menu is open cannot enlarge the selection.
    watermark: i64,
}

/// Same filters as `list_articles`, but also returns the snapshot watermark
/// used to bound the list's above/below read actions.
#[tauri::command]
pub async fn list_articles_page(
    state: State<'_, AppState>,
    query: ArticleQuery,
    unread_only: bool,
    search: Option<String>,
    oldest_first: bool,
    limit: i64,
    offset: i64,
) -> AppResult<ArticleListPage> {
    let conn = state.read().await;
    let (articles, watermark) = db::list_articles_page(
        &conn,
        &query,
        unread_only,
        search.as_deref(),
        oldest_first,
        limit,
        offset,
    )?;
    Ok(ArticleListPage { articles, watermark })
}

/// 0-based position of `article_id` in the list `query` would produce (same
/// unread filter + sort), or `None` if it isn't in that list. The frontend uses
/// it to page the virtual list down to an article opened from search and scroll
/// it into view.
#[tauri::command]
pub async fn article_index(
    state: State<'_, AppState>,
    query: ArticleQuery,
    unread_only: bool,
    oldest_first: bool,
    article_id: i64,
) -> AppResult<Option<i64>> {
    let conn = state.read().await;
    db::article_index(&conn, &query, unread_only, oldest_first, article_id)
}

#[tauri::command]
pub async fn get_article(state: State<'_, AppState>, id: i64) -> AppResult<ArticleDetail> {
    let conn = state.read().await;
    db::get_article(&conn, id)
}

/// Schedule a REST outbox flush in the background when the article belongs to
/// an enabled, verified REST account. Local projection/Outbox intent already
/// committed; network delivery never blocks the UI response.
fn kick_rest_outbox_if_needed(app: &AppHandle, route: miniflux_rest::states::StateRoute) {
    if let miniflux_rest::states::StateRoute::Rest { account_id, .. } = route {
        let handle = app.clone();
        tauri::async_runtime::spawn(async move {
            let _ = miniflux_rest_flush(&handle, &account_id).await;
        });
    }
}

/// Refresh the two unread surfaces — the Dock badge and the menu-bar tray —
/// after an operation that changed the unread count.
async fn refresh_unread_surfaces(app: &AppHandle) {
    crate::notify::update_badge(app).await;
    crate::tray::refresh(app).await;
}

/// Refresh native unread surfaces and schedule a REST outbox flush when a
/// verified account is active. Shared by view-wide and relative (above/below)
/// mark-read commands.
///
/// Deliberately does NOT emit `feeds-updated`: that event refetches the active
/// article list, which would make rows disappear immediately after a read
/// action. The command result returns the changed ids so the webview patches
/// its cached rows in place and only refreshes counts/feeds, keeping the user's
/// current list position stable.
async fn finish_bulk_read(app: &AppHandle) -> AppResult<()> {
    refresh_unread_surfaces(app).await;
    let state = app.state::<AppState>();
    if let Some(acc) = {
        let conn = state.db.lock().await;
        miniflux_rest::accounts::active_account(&conn)?
    } {
        kick_rest_outbox_if_needed(
            app,
            miniflux_rest::states::StateRoute::Rest {
                article_id: 0,
                account_id: acc.account_id,
                remote_entry_id: 0,
            },
        );
    }
    Ok(())
}

#[tauri::command]
pub async fn mark_read(app: AppHandle, id: i64, read: bool) -> AppResult<()> {
    let route = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        miniflux_rest::states::set_read(&conn, id, read)?
    };
    refresh_unread_surfaces(&app).await;
    kick_rest_outbox_if_needed(&app, route);
    Ok(())
}

#[tauri::command]
pub async fn mark_starred(app: AppHandle, id: i64, starred: bool) -> AppResult<()> {
    let route = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        miniflux_rest::states::set_starred(&conn, id, starred)?
    };
    kick_rest_outbox_if_needed(&app, route);
    Ok(())
}

#[tauri::command]
pub async fn mark_read_later(state: State<'_, AppState>, id: i64, value: bool) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_read_later(&conn, id, value)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkedReadResult {
    count: usize,
    /// The rows that actually flipped from unread to read. The frontend patches
    /// these ids into its cached lists so read rows stay in place (no refetch /
    /// list jump) while unread-only membership catches up on the next fetch.
    ids: Vec<i64>,
}

#[tauri::command]
pub async fn mark_all_read(app: AppHandle, query: ArticleQuery) -> AppResult<MarkedReadResult> {
    let changed = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        miniflux_rest::states::mark_all_read_changed(&conn, &query)?
    };
    finish_bulk_read(&app).await?;
    Ok(MarkedReadResult {
        count: changed.len(),
        ids: changed,
    })
}

/// Mark unread articles above or below `anchor_id` in the current list order.
/// The target ids are resolved once, under the writer lock, before any state is
/// changed; `snapshot_max_id` additionally excludes rows inserted by a refresh
/// after the list page was read. Therefore a concurrent refresh can add new
/// unread articles but they can never be swallowed by this action.
#[tauri::command]
pub async fn mark_relative_read(
    app: AppHandle,
    query: ArticleQuery,
    unread_only: bool,
    oldest_first: bool,
    anchor_id: i64,
    above: bool,
    snapshot_max_id: i64,
) -> AppResult<MarkedReadResult> {
    let changed = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        let ids = db::list_article_ids_on_side(
            &conn,
            &query,
            unread_only,
            oldest_first,
            anchor_id,
            above,
            snapshot_max_id,
        )?;
        miniflux_rest::states::mark_ids_read_changed(&conn, &ids)?
    };
    if !changed.is_empty() {
        finish_bulk_read(&app).await?;
    }
    Ok(MarkedReadResult {
        count: changed.len(),
        ids: changed,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SmartCounts {
    unread: i64,
    starred: i64,
    read_later: i64,
}

#[tauri::command]
pub async fn smart_counts(state: State<'_, AppState>) -> AppResult<SmartCounts> {
    let conn = state.read().await;
    let (unread, starred, read_later) = db::smart_counts(&conn)?;
    Ok(SmartCounts {
        unread,
        starred,
        read_later,
    })
}

// ─────────────────────────── full-text extraction ───────────────────────────

/// Fetch the article's source page and extract its full text (Readability).
/// Stores the result so subsequent reads are instant/offline.
#[tauri::command]
pub async fn extract_fulltext(state: State<'_, AppState>, article_id: i64) -> AppResult<String> {
    // REST-managed articles: temporary extraction only. The result is returned
    // for in-memory display and is never written to SQLite, FTS, persistent
    // AI/translation caches, or the server.
    let rest_route = {
        let conn = state.read().await;
        if db::is_rest_article(&conn, article_id)? {
            Some(miniflux_rest::states::route_for_article(&conn, article_id)?)
        } else { None }
    };
    if let Some(miniflux_rest::states::StateRoute::Rest { account_id, .. }) = rest_route {
        let (url, binding_rev, content_rev, auto) = {
            let conn = state.read().await;
            let detail = db::get_article(&conn, article_id)?;
            let url = miniflux_rest::temp_extract::rest_temp_url(detail.url.as_deref())?;
            let (b, c): (i64, i64) = conn.query_row("SELECT a.binding_revision, l.content_revision FROM miniflux_rest_entry_links l JOIN miniflux_rest_accounts a ON a.account_id = l.account_id WHERE l.local_article_id = ?1", rusqlite::params![article_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let auto = miniflux_rest::accounts::auto_extract_enabled(&conn, &account_id)?;
            (url, b, c, auto)
        };
        // Explicit manual extraction is always allowed; automatic only when
        // the REST account opted in. Callers that pass mode check it here.
        let _ = auto;
        let key = miniflux_rest::temp_extract::cache_key(&account_id, article_id, binding_rev, content_rev, &url, "readability");
        {
            let mut cache = state.temp_cache.lock().await;
            if let Some(hit) = cache.get(&key) { return Ok(hit.html.clone()); }
        }
        let policy = miniflux_rest::TempFetchPolicy::default();
        let value = miniflux_rest::temp_extract::extract_rest_temporary(&url, &policy).await?;
        let value = miniflux_rest::temp_extract::finalize_for_cache(value);
        let html = value.html.clone();
        state.temp_cache.lock().await.insert(key, value);
        return Ok(html);
    }
    let url = {
        let conn = state.read().await;
        db::get_article(&conn, article_id)?
            .url
            .ok_or_else(|| AppError::code("noArticleUrl"))?
    };

    let http = state.http();
    let (bytes, ct, final_url) = fetch::get(&http, &url).await?;
    // Decode in the page's declared charset — a non-UTF-8 page (Shift-JIS,
    // GBK, ISO-8859-1, …) would otherwise become mojibake before Readability.
    let html = fetch::decode_html(&bytes, ct.as_deref());
    let lead_image = extraction::lead_image(&html, &final_url);

    // Readability is not Send — run it on the blocking pool.
    let extraction_url = final_url.clone();
    let extracted =
        tokio::task::spawn_blocking(move || extraction::extract_article(&html, &extraction_url))
            .await
            .map_err(|e| AppError::other(format!("extraction task: {e}")))??;
    let image_url = sanitize::first_image(&extracted).or(lead_image);

    let conn = state.db.lock().await;
    db::set_extracted_html(&conn, article_id, &extracted, image_url.as_deref())?;
    Ok(extracted)
}

// ─────────────────────────── image download ───────────────────────────

/// A mainstream browser User-Agent. Some image hosts gate on it in addition to
/// the `Referer`; sending a browser UA (and no Referer) mirrors what the webview
/// itself does when it renders the image, so a save succeeds wherever the inline
/// render did.
const IMAGE_UA: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) \
    AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15";

/// Upper bound on a saved image, so a hostile or mistyped URL can't balloon
/// memory. Well above any real article image.
const MAX_IMAGE_BYTES: u64 = 25 * 1024 * 1024;

/// The `Referer` values to try, in order, when fetching an image. Hotlink
/// protection cuts both ways: blacklist hosts (`*.sinaimg.cn`) 403 a foreign
/// Referer but serve a bare request, while others (`cdnfile.sspai.com`) 403 a
/// bare request and demand a Referer be present; strict whitelist CDNs accept
/// only their own site — which the article URL satisfies. No single value
/// works everywhere, so the fetch walks this chain until one succeeds.
fn referer_candidates(image_url: &str, page_url: Option<&str>) -> Vec<Option<String>> {
    let mut out = vec![None];
    if let Ok(u) = Url::parse(image_url) {
        let origin = u.origin().ascii_serialization();
        if origin != "null" {
            out.push(Some(format!("{origin}/")));
        }
    }
    if let Some(p) = page_url {
        if (p.starts_with("http://") || p.starts_with("https://")) && Url::parse(p).is_ok() {
            let candidate = Some(p.to_string());
            if !out.contains(&candidate) {
                out.push(candidate);
            }
        }
    }
    out
}

/// Fetch a feed image's bytes.
///
/// Done in Rust rather than via the webview so the request's `Referer` can be
/// controlled: it walks [`referer_candidates`] (none → image origin → article
/// URL) until the host serves the image, which covers both blacklist- and
/// whitelist-style hotlink protection. `page_url` is the article's link, used
/// as the final candidate. Transport errors abort the chain — a different
/// Referer can't fix an unreachable host — only HTTP status errors advance it.
async fn fetch_image_bytes(
    http: &reqwest::Client,
    url: &str,
    page_url: Option<&str>,
) -> AppResult<Vec<u8>> {
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(AppError::code("badImageUrl"));
    }
    let mut last_err = AppError::code("badImageUrl");
    for referer in referer_candidates(url, page_url) {
        let mut req = http.get(url).header("User-Agent", IMAGE_UA);
        if let Some(r) = &referer {
            req = req.header("Referer", r.as_str());
        }
        match req.send().await?.error_for_status() {
            Err(e) => last_err = e.into(),
            Ok(resp) => {
                if resp.content_length().is_some_and(|n| n > MAX_IMAGE_BYTES) {
                    return Err(AppError::code("imageTooLarge"));
                }
                let bytes = resp.bytes().await?;
                if bytes.len() as u64 > MAX_IMAGE_BYTES {
                    return Err(AppError::code("imageTooLarge"));
                }
                return Ok(bytes.to_vec());
            }
        }
    }
    Err(last_err)
}

/// Fetch an image's bytes for the webview — the retry path for images the
/// webview itself failed to load. See [`fetch_image_bytes`] for why the fetch
/// lives in Rust.
#[tauri::command]
pub async fn fetch_image(
    state: State<'_, AppState>,
    url: String,
    page_url: Option<String>,
) -> AppResult<Vec<u8>> {
    let http = state.http();
    fetch_image_bytes(&http, &url, page_url.as_deref()).await
}

/// The reader's "Save image" action. Fetches the bytes through the same
/// hotlink-protection walk as [`fetch_image`], then hands them to a native save
/// dialog and writes the chosen file — all in Rust, so a large image never
/// round-trips the JSON-shaped IPC channel as a number array.
///
/// Returns `false` when the user cancels the dialog; the frontend shows a
/// success toast only when a file was actually written.
#[tauri::command]
pub async fn save_image(
    app: AppHandle,
    url: String,
    page_url: Option<String>,
) -> AppResult<bool> {
    // Fetch first: a failed or unsupported URL errors out without ever showing
    // a dangling save dialog.
    let http = app.state::<AppState>().http();
    let bytes = fetch_image_bytes(&http, &url, page_url.as_deref()).await?;
    let path = app
        .dialog()
        .file()
        .add_filter(
            "Image",
            &["png", "jpg", "jpeg", "gif", "webp", "svg", "avif", "bmp", "ico"],
        )
        .set_file_name(image_filename(&url))
        .blocking_save_file();
    let Some(path) = path else {
        return Ok(false); // user cancelled
    };
    let path = path
        .into_path()
        .map_err(|_| AppError::other("save dialog returned a non-file path"))?;
    write_bytes(path, bytes).await?;
    Ok(true)
}

/// A sensible default save filename for an image URL: its last path segment
/// (query and fragment stripped), falling back to "image".
fn image_filename(url: &str) -> String {
    Url::parse(url)
        .ok()
        .and_then(|u| {
            u.path_segments()
                .and_then(|mut s| s.next_back())
                .map(|n| n.to_string())
        })
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "image".to_string())
}

// ─────────────────────────── OPML ───────────────────────────

#[tauri::command]
pub async fn import_opml(app: AppHandle, content: String) -> AppResult<usize> {
    let imported = opml::parse(&content)?;
    let count = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        // One transaction for the whole import — a mid-list failure rolls
        // back rather than leaving feeds (and auto-created folders) partly
        // imported.
        let tx = conn.unchecked_transaction()?;
        let mut added = 0;
        for feed in imported {
            if db::find_feed_by_url(&tx, &feed.feed_url)?.is_some() {
                continue;
            }
            let folder_id = match &feed.folder {
                Some(name) => Some(db::folder_id_by_name(&tx, name)?),
                None => None,
            };
            let source_type = parse::detect_source_type(&feed.feed_url);
            db::insert_feed(
                &tx,
                &feed.feed_url,
                None,
                &feed.title,
                None,
                source_type,
                folder_id,
            )?;
            added += 1;
        }
        tx.commit()?;
        added
    };
    // Newly imported feeds have no articles yet — kick off a refresh. Pass
    // wait_if_busy so it queues behind any in-flight refresh instead of
    // skipping and leaving the imported feeds empty until the next tick.
    let app2 = app.clone();
    tauri::async_runtime::spawn(async move {
        let _ =
            scheduler::refresh_all(&app2, None, true, scheduler::RefreshScope::All).await;
    });
    Ok(count)
}

#[tauri::command]
pub async fn export_opml(state: State<'_, AppState>) -> AppResult<String> {
    let conn = state.read().await;
    let feeds = db::feeds_for_export(&conn)?;
    opml::build(&feeds)
}

// ─────────────────────────── file read / write ───────────────────────────

/// Write bytes to `path` off the async runtime's blocking pool, so a large
/// write can't stall the runtime. `path` is a destination the user picked in a
/// native save dialog.
async fn write_bytes(path: PathBuf, bytes: Vec<u8>) -> AppResult<()> {
    let display = path.display().to_string();
    tauri::async_runtime::spawn_blocking(move || std::fs::write(&path, &bytes))
        .await
        .map_err(|e| AppError::other(format!("write {display}: {e}")))?
        .map_err(|e| AppError::other(format!("write {display}: {e}")))
}

/// Keep destination selection and writing in the same trusted command: the
/// webview can never supply an arbitrary filesystem path.
#[tauri::command]
pub async fn save_text_file(
    app: AppHandle,
    content: String,
    default_name: String,
    filter_name: String,
    extensions: Vec<String>,
) -> AppResult<bool> {
    let extensions: Vec<&str> = extensions.iter().map(String::as_str).collect();
    let Some(path) = app.dialog().file()
        .add_filter(filter_name, &extensions)
        .set_file_name(default_name)
        .blocking_save_file() else { return Ok(false); };
    let path = path.into_path()
        .map_err(|_| AppError::other("save dialog returned a non-file path"))?;
    write_bytes(path, content.into_bytes()).await?;
    Ok(true)
}

// ─────────────────────────── settings ───────────────────────────

#[tauri::command]
pub async fn get_setting(state: State<'_, AppState>, key: String) -> AppResult<Option<String>> {
    let conn = state.read().await;
    db::get_setting(&conn, &key)
}

#[tauri::command]
pub async fn set_setting(
    state: State<'_, AppState>,
    key: String,
    value: String,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_setting(&conn, &key, &value)
}

#[tauri::command]
pub async fn configure_ai_provider(
    state: State<'_, AppState>, provider: String, model: Option<String>, base_url: Option<String>,
) -> AppResult<(String, String)> {
    let conn = state.db.lock().await;
    db::configure_ai_provider(&conn, &provider, model.as_deref(), base_url.as_deref())
}

// ─────────────────────────── AI ───────────────────────────

/// Load the AI provider configuration from the settings table.
fn load_ai_config(conn: &rusqlite::Connection) -> AppResult<AiConfig> {
    AiConfig::new(
        db::get_setting(conn, "ai_provider")?,
        db::get_setting(conn, "ai_api_key")?,
        db::get_setting(conn, "ai_model")?,
        db::get_setting(conn, "ai_base_url")?,
    )
}

/// Stream a chat completion to the webview `on_token` channel, then emit the
/// terminal `Done` / `Error` event. Bridges the UI-free
/// [`ai::stream_chat`] sink (which only forwards text deltas) back to the
/// `AiEvent` channel the frontend listens on; a dropped channel asks the stream
/// to stop early (the sink returns `false`).
async fn stream_to_channel(
    http: &reqwest::Client,
    cfg: &AiConfig,
    system: &str,
    user: &str,
    on_token: &Channel<AiEvent>,
    max_tokens: u32,
) -> AppResult<ai::ChatOutcome> {
    let mut sink = |delta: &str| on_token.send(AiEvent::Delta(delta.to_string())).is_ok();
    let result = ai::stream_chat(http, cfg, system, user, &mut sink, max_tokens).await;
    match &result {
        Ok(_) => {
            let _ = on_token.send(AiEvent::Done);
        }
        Err(e) => {
            let _ = on_token.send(AiEvent::Error(e.to_string()));
        }
    }
    result
}

/// Resolve a translation engine chosen by the caller (the reader's translate
/// switcher) into what it needs. `engine` is one of `google` / `bing` / `deepl`
/// / `llm`; anything else falls back to the LLM. Google, DeepL and Bing are
/// keyless free endpoints; only the LLM path needs credentials (the shared AI
/// provider config). The engine is picked per translation.
fn build_translate_selection(
    conn: &rusqlite::Connection,
    engine: &str,
) -> AppResult<translate::Selection> {
    Ok(match engine {
        "google" => translate::Selection::Google,
        "bing" => translate::Selection::Bing,
        "deepl" => translate::Selection::Deepl,
        _ => translate::Selection::Llm(load_ai_config(conn)?),
    })
}

/// Truncate to at most `max` characters without splitting a UTF-8 boundary.
fn truncate(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// A system-prompt directive so AI output matches the UI language rather than
/// defaulting to whatever language the source article happens to be in.
fn response_language(conn: &rusqlite::Connection) -> &'static str {
    match db::get_setting(conn, "language").ok().flatten().as_deref() {
        Some("zh") => "\n\nAlways write your response in Simplified Chinese.",
        Some("ja") => "\n\nAlways write your response in Japanese.",
        _ => "\n\nAlways write your response in English.",
    }
}

/// The article-translation target language code: the dedicated
/// `translate_target_lang` setting, falling back to the UI `language`, then
/// English. Stored as a code (`en` / `zh` / `ja`); `translate::language_name`
/// maps it to the name used in the prompt.
fn translate_target_lang(conn: &rusqlite::Connection) -> String {
    db::get_setting(conn, "translate_target_lang")
        .ok()
        .flatten()
        .or_else(|| db::get_setting(conn, "language").ok().flatten())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "en".to_string())
}

/// Check the AI provider configuration with one minimal request, so the
/// settings UI can say whether the key / Base URL / model actually work
/// instead of leaving the user to guess.
///
/// The arguments are what the settings form currently holds: the button has to
/// work before the fields are saved. Omitted arguments use stored settings;
/// explicit empty model/URL values use the provider defaults.
#[tauri::command]
pub async fn ai_test(
    state: State<'_, AppState>,
    provider: Option<String>,
    api_key: Option<String>,
    model: Option<String>,
    base_url: Option<String>,
) -> AppResult<ai::TestOutcome> {
    let cfg = {
        let conn = state.read().await;
        let stored = |key: &str| db::get_setting(&conn, key).ok().flatten();
        AiConfig::new(
            provider.or_else(|| stored("ai_provider")),
            api_key.or_else(|| stored("ai_api_key")),
            model.or_else(|| stored("ai_model")),
            base_url.or_else(|| stored("ai_base_url")),
        )?
    };
    let http = state.http();
    ai::test_connection(&http, &cfg).await
}

/// For REST-managed articles, the content/binding generation that persistent
/// derived caches must match. Local RSS articles return None (legacy behavior
/// unchanged).
fn rest_content_version(conn: &rusqlite::Connection, article_id: i64) -> AppResult<Option<(i64, i64)>> {
    Ok(conn.query_row(
        "SELECT l.content_revision, a.binding_revision FROM miniflux_rest_entry_links l JOIN miniflux_rest_accounts a ON a.account_id = l.account_id WHERE l.local_article_id = ?1",
        rusqlite::params![article_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).ok())
}

/// `(account_id, binding_revision, content_revision)` for a REST article, used
/// to key session-only temporary extraction and its derived results.
fn rest_identity(conn: &rusqlite::Connection, article_id: i64) -> AppResult<(String, i64, i64)> {
    conn.query_row(
        "SELECT l.account_id, a.binding_revision, l.content_revision FROM miniflux_rest_entry_links l JOIN miniflux_rest_accounts a ON a.account_id=l.account_id WHERE l.local_article_id = ?1",
        rusqlite::params![article_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).map_err(|_| AppError::code("notRestArticle"))
}

/// Stream an AI summary of one article; the full summary is also persisted.
#[tauri::command]
pub async fn ai_summarize(
    state: State<'_, AppState>,
    article_id: i64,
    on_token: Channel<AiEvent>,
    use_temporary: Option<bool>,
) -> AppResult<()> {
    let (title, body, cfg, lang, rest_rev) = {
        let conn = state.read().await;
        let (title, body) = db::article_text(&conn, article_id)?;
        let rest_rev = rest_content_version(&conn, article_id)?;
        let body = if rest_rev.is_some() && use_temporary.unwrap_or(false) {
            let detail = db::get_article(&conn, article_id)?;
            let (account, binding, content) = rest_identity(&conn, article_id)?;
            let url = detail.url.clone().unwrap_or_default();
            let key = miniflux_rest::temp_extract::cache_key(&account, article_id, binding, content, &url, "readability");
            let temp_html = state.temp_cache.lock().await.get(&key).map(|v| v.html.clone());
            match temp_html { Some(html) => sanitize::html_to_text(&html), None => body }
        } else { body };
        (title, body, load_ai_config(&conn)?, response_language(&conn), rest_rev)
    };
    // A title-only item (link-aggregator posts, some podcast/video feeds carry
    // no body text) gives the model nothing to summarize. Without this guard it
    // would invent a "summary" from the bare title alone — and that fabricated
    // text would then be persisted to `ai_summary`. Bail out the same way
    // `ai_ask` / `ai_digest` do when their input is empty.
    if body.trim().is_empty() {
        return Err(AppError::code("noArticleBody"));
    }
    // The drawer renders the response as markdown (.ai-prose styles paragraphs,
    // bullets, and bold), so we ask for structured output instead of a single
    // dense paragraph — the reader can scan a TL;DR + bullets far faster.
    let system = format!(
        "You are a sharp news editor. Summarize the article so a reader can \
         decide whether to read it in full.\n\n\
         Format the response in markdown using exactly this shape:\n\
         **TL;DR** — One sentence capturing the single most important point.\n\n\
         - Key fact, finding, or claim (under ~20 words)\n\
         - Another key point\n\
         - 3 to 5 bullets total, one idea each, no nested bullets\n\n\
         Output only this structure. No preamble, no closing remarks, no \
         section headers, no extra prose.{lang}"
    );
    let user = format!("Title: {title}\n\n{}", truncate(&body, 8000));

    let http = state.http();
    let outcome = stream_to_channel(&http, &cfg, &system, &user, &on_token, ai::MAX_TOKENS).await?;
    // Persist only a summary that streamed to completion. If the user closed
    // the AI panel mid-stream the channel was dropped and `outcome.text` holds
    // just a truncated fragment — caching that would make the next open show a
    // broken half-summary with no way to regenerate it.
    if outcome.completed && !outcome.text.trim().is_empty() {
        let conn = state.db.lock().await;
        // REST-managed summaries are session-only (the input may be temporary
        // enhanced content, which is never persisted). The streamed result is
        // still delivered through the channel above; only the cache write is skipped.
        if rest_rev.is_none() {
            db::set_ai_summary(&conn, article_id, outcome.text.trim())?;
        } else if use_temporary.unwrap_or(false) {
            // Session-only derived cache for the temporary reader; never persisted.
            if let Ok((account, binding, content)) = rest_identity(&conn, article_id) {
                if let Ok(detail) = db::get_article(&conn, article_id) {
                    let url = detail.url.clone().unwrap_or_default();
                    let key = miniflux_rest::temp_extract::cache_key(&account, article_id, binding, content, &url, "readability");
                    drop(conn);
                    state.temp_cache.lock().await.insert_derived(key, "summary", outcome.text.trim().to_string());
                }
            }
        }
    }
    Ok(())
}

/// Answer a question using the user's subscribed articles as RAG context.
/// Retrieval currently uses FTS5 keyword search (semantic search is Phase 5).
#[tauri::command]
pub async fn ai_ask(
    state: State<'_, AppState>,
    question: String,
    on_token: Channel<AiEvent>,
) -> AppResult<()> {
    let (cfg, context, lang) = {
        let conn = state.read().await;
        let cfg = load_ai_config(&conn)?;
        // RAG retrieval is recall-oriented: match articles that share *any* of
        // the question's keywords. `list_articles` AND-joins every search word,
        // which for a natural-language question matches nothing.
        let hits = db::search_articles_for_rag(&conn, &question, 6)?;
        let mut context = String::new();
        for (id, _title, feed_title) in hits {
            let (title, body) = db::article_text(&conn, id)?;
            context.push_str(&format!(
                "## {} — {}\n{}\n\n",
                title,
                feed_title,
                truncate(&body, 1200)
            ));
        }
        (cfg, context, response_language(&conn))
    };

    let system = format!(
        "You answer the user's question using only the provided \
         articles from their RSS subscriptions. Cite the article \
         titles you draw from. If the articles do not contain the \
         answer, say so plainly.{lang}"
    );
    let user = if context.trim().is_empty() {
        format!("No relevant articles were found.\n\nQuestion: {question}")
    } else {
        format!("Articles from the user's feeds:\n\n{context}---\n\nQuestion: {question}")
    };

    let http = state.http();
    stream_to_channel(&http, &cfg, &system, &user, &on_token, ai::MAX_TOKENS).await?;
    Ok(())
}

/// Stream an AI briefing that synthesizes the most recent articles by theme.
#[tauri::command]
pub async fn ai_digest(
    state: State<'_, AppState>,
    on_token: Channel<AiEvent>,
) -> AppResult<()> {
    let (cfg, articles, lang) = {
        let conn = state.read().await;
        (
            load_ai_config(&conn)?,
            db::digest_source(&conn, 30)?,
            response_language(&conn),
        )
    };
    if articles.is_empty() {
        return Err(AppError::code("noArticles"));
    }

    let mut corpus = String::new();
    for (title, feed, text) in &articles {
        corpus.push_str(&format!("- [{feed}] {title}: {}\n", truncate(text, 400)));
    }

    let system = format!(
        "You are the user's personal news briefer. From the recent \
         articles, write a crisp briefing: group related items into \
         2-4 themed sections with short headers, lead with what \
         matters most, and keep it skimmable. Plain prose, no preamble.{lang}"
    );
    let user = format!("Recent articles from my feeds:\n\n{corpus}");

    let http = state.http();
    stream_to_channel(&http, &cfg, &system, &user, &on_token, ai::MAX_TOKENS).await?;
    Ok(())
}

/// Progress events streamed to the frontend during a translation. Reported once
/// per batch (a group of whole blocks), never per token: token-level IPC across
/// a full article would flood the webview's main thread and freeze the UI.
#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase", tag = "type", content = "data")]
pub enum TranslateEvent {
    /// The number of batches the body was split into, sent before any batch.
    Start { total: usize },
    /// One freshly translated, sanitized batch of HTML, plus how many batches
    /// have completed so far.
    Batch { html: String, done: usize },
    /// The full sanitized translation, sent once on completion.
    Done { html: String },
}


#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArticlePreviewTranslation {
    article_id: i64,
    title: String,
    snippet: String,
    lang: String,
    engine: String,
}

fn escape_preview_text(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn preview_translation_html(title: &str, snippet: &str) -> String {
    format!(
        "<h1>{}</h1><p>{}</p>",
        escape_preview_text(title),
        escape_preview_text(snippet)
    )
}

fn text_for_selector(fragment: &str, selector: &str) -> String {
    let doc = scraper::Html::parse_fragment(fragment);
    let selector = scraper::Selector::parse(selector).expect("static preview selector");
    doc.select(&selector)
        .next()
        .map(|el| el.text().collect::<Vec<_>>().join(" "))
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Translate only the lightweight fields needed by the article list. This does
/// not reuse `ai_translate`: the reader command translates full article HTML,
/// whereas the list needs title + short body preview jobs that can be scheduled
/// as rows enter the virtualized viewport.
#[tauri::command]
pub async fn translate_article_preview(
    state: State<'_, AppState>,
    article_id: i64,
    lang: String,
    engine: String,
    use_temporary: Option<bool>,
) -> AppResult<ArticlePreviewTranslation> {
    let _ = use_temporary;
    let engine = if engine.trim().is_empty() {
        "llm".to_string()
    } else {
        engine
    };
    let rest_rev;
    let (title, snippet, sel, target) = {
        let conn = state.read().await;
        rest_rev = rest_content_version(&conn, article_id)?;
        let target = if lang.trim().is_empty() {
            translate_target_lang(&conn)
        } else {
            lang
        };
        if let Some((title, snippet)) =
            db::get_preview_translation(&conn, article_id, &target, &engine)?
        {
            return Ok(ArticlePreviewTranslation {
                article_id,
                title,
                snippet,
                lang: target,
                engine,
            });
        }
        let (title, body) = db::article_preview_text(&conn, article_id)?;
        (
            title,
            truncate(body.trim(), db::PREVIEW_SNIPPET_CHARS),
            build_translate_selection(&conn, &engine)?,
            target,
        )
    };
    if title.trim().is_empty() && snippet.trim().is_empty() {
        return Err(AppError::code("noArticleBody"));
    }

    let http = state.http();
    let backend = translate::ready(&http, sel).await?;
    // Reuse the reader's canonical translation prompt rather than a second copy:
    // the preview fragment is just an `<h1>`/`<p>` pair, so "preserve every HTML
    // tag" covers it, and a single prompt can never drift between the two paths.
    let system = translate::translate_system_prompt(translate::language_name(&target));
    let source = preview_translation_html(&title, &snippet);
    let raw = backend.translate_batch(&http, &system, &source, &target).await?;
    let clean = sanitize::sanitize(raw.trim(), None);
    let translated_title = text_for_selector(&clean, "h1");
    let translated_snippet = text_for_selector(&clean, "p");
    if translated_title.trim().is_empty() && translated_snippet.trim().is_empty() {
        return Err(AppError::code("emptyPreviewTranslation"));
    }

    {
        let conn = state.db.lock().await;
        let (current_title, current_body) = db::article_preview_text(&conn, article_id)?;
        let current_snippet = truncate(current_body.trim(), db::PREVIEW_SNIPPET_CHARS);
        if current_title != title || current_snippet != snippet {
            return Err(AppError::code("articlePreviewChanged"));
        }
        if let (Some(before), Some(now_version)) = (rest_rev, rest_content_version(&conn, article_id)?) {
            if before != now_version {
                return Err(AppError::code("articlePreviewChanged"));
            }
        }
        // REST-managed preview translations are session responses only; they
        // must not be persisted in article_preview_translations or REST caches.
        if rest_rev.is_none() {
            db::set_preview_translation(
                &conn,
                article_id,
                &translated_title,
                &translated_snippet,
                &target,
                &engine,
            )?;
        }
    }

    Ok(ArticlePreviewTranslation {
        article_id,
        title: translated_title,
        snippet: translated_snippet,
        lang: target,
        engine,
    })
}

/// Translate one article's body into the configured target language, reporting
/// progress per batch over `on_event`. The body is split into batches of whole
/// blocks (so long articles and the per-request token cap are both handled) and
/// translated batch by batch with the HTML structure preserved. The reassembled,
/// sanitized result is cached on the article row and reused on the next open.
///
/// The work runs to completion independently of the reader view, so the frontend
/// can start several translations at once and switch articles without
/// interrupting any of them.
#[tauri::command]
pub async fn ai_translate(
    state: State<'_, AppState>,
    article_id: i64,
    lang: String,
    engine: String,
    on_event: Channel<TranslateEvent>,
    use_temporary: Option<bool>,
) -> AppResult<()> {
    let rest_rev;
    let (source_html, sel, target) = {
        let conn = state.read().await;
        rest_rev = rest_content_version(&conn, article_id)?;
        let detail = db::get_article(&conn, article_id)?;
        // Translate the richest body available: the extracted full text when the
        // user has run extraction, otherwise the feed's own HTML.
        let source = detail
            .extracted_html
            .filter(|s| !s.trim().is_empty())
            .or(detail.content_html)
            .unwrap_or_default();
        // The reader picks the target language and engine per translation; fall
        // back to the stored default only if the caller sent none.
        let target = if lang.trim().is_empty() {
            translate_target_lang(&conn)
        } else {
            lang
        };
        (source, build_translate_selection(&conn, &engine)?, target)
    };
    // REST transient route: when the user explicitly enables temporary full
    // text for the current view, translate its sanitized session HTML. The
    // result is streamed only for display and never enters SQLite caches.
    if rest_rev.is_some() && use_temporary.unwrap_or(false) {
        let (temp_key, session_html) = {
            let conn = state.read().await;
            let detail = db::get_article(&conn, article_id)?;
            let (account, binding, content) = rest_identity(&conn, article_id)?;
            let url = detail.url.clone().unwrap_or_default();
            let key = miniflux_rest::temp_extract::cache_key(&account, article_id, binding, content, &url, "readability");
            drop(conn);
            let html = state.temp_cache.lock().await.get(&key).map(|v| v.html.clone());
            let html = html.unwrap_or_else(|| detail.content_html.clone().unwrap_or_default());
            (key, html)
        };
        if !session_html.trim().is_empty() {
            let http = state.http();
            let backend = translate::ready(&http, sel).await?;
            let batches = translate::chunk_blocks(&session_html, translate::chunk_budget(&engine));
            let _ = on_event.send(TranslateEvent::Start { total: batches.len() });
            let system = translate::translate_system_prompt(translate::language_name(&target));
            let mut full = String::new();
            for (i, batch) in batches.iter().enumerate() {
                let raw = backend.translate_batch(&http, &system, batch, &target).await?;
                let clean = sanitize::sanitize(raw.trim(), None);
                full.push_str(&clean);
                full.push('\n');
                let _ = on_event.send(TranslateEvent::Batch { html: clean, done: i + 1 });
            }
            let final_html = full.trim().to_string();
            let kind = format!("translation:{target}:{engine}");
            state.temp_cache.lock().await.insert_derived(temp_key, &kind, final_html.clone());
            let _ = on_event.send(TranslateEvent::Done { html: final_html });
            return Ok(());
        }
    }
    if source_html.trim().is_empty() {
        return Err(AppError::code("noArticleBody"));
    }

    let http = state.http();
    // Resolve the chosen engine (fetching Bing's auth token, if selected) before
    // the loop, so a credential or network failure surfaces before any progress
    // is reported rather than mid-stream.
    let backend = translate::ready(&http, sel).await?;

    // Split by an engine-specific budget so a short article translates in one
    // request and a long one is chunked to fit the engine's per-call limits.
    let batches = translate::chunk_blocks(&source_html, translate::chunk_budget(&engine));
    let total = batches.len();
    let _ = on_event.send(TranslateEvent::Start { total });

    let system = translate::translate_system_prompt(translate::language_name(&target));
    let mut full = String::new();
    for (i, batch) in batches.iter().enumerate() {
        let raw = backend.translate_batch(&http, &system, batch, &target).await?;
        // Engine output (LLM or machine translation) is untrusted, so each batch
        // passes through the same sanitizer as feed HTML before it reaches the
        // webview or the database. Source URLs are already absolute (sanitized at
        // ingestion), so no base is needed.
        let clean = sanitize::sanitize(raw.trim(), None);
        full.push_str(&clean);
        full.push('\n');
        let _ = on_event.send(TranslateEvent::Batch { html: clean, done: i + 1 });
    }

    let final_html = full.trim().to_string();
    // REST-managed articles: translation is returned to the current session only.
    // It is never written to SQLite/derived caches (the translation input may
    // be a temporary full-text enhancement, which is never persisted).
    if !final_html.is_empty() && rest_rev.is_none() {
        let conn = state.db.lock().await;
        db::set_translation(&conn, article_id, &final_html, &target)?;
    }
    let _ = on_event.send(TranslateEvent::Done { html: final_html });
    Ok(())
}

// ─────────────────────────── storage ───────────────────────────

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageStats {
    db_bytes: i64,
    article_count: i64,
    feed_count: i64,
}

#[tauri::command]
pub async fn storage_stats(state: State<'_, AppState>) -> AppResult<StorageStats> {
    let conn = state.read().await;
    let (db_bytes, article_count, feed_count) = db::storage_stats(&conn)?;
    Ok(StorageStats {
        db_bytes,
        article_count,
        feed_count,
    })
}

/// Delete read articles older than `days` (starred / read-later are kept).
#[tauri::command]
pub async fn cleanup_articles(app: AppHandle, days: i64) -> AppResult<usize> {
    let n = {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        db::cleanup_old_articles(&conn, days)?
    };
    let _ = app.emit("feeds-updated", 0);
    Ok(n)
}

/// Reclaim free database pages.
#[tauri::command]
pub async fn vacuum_db(state: State<'_, AppState>) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::vacuum(&conn)
}

/// Clear every stored setting (AI keys, sync credentials, preferences).
#[tauri::command]
pub async fn reset_settings(state: State<'_, AppState>) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::reset_settings(&conn)
}

/// Delete all feeds, folders and articles. Irreversible.
#[tauri::command]
pub async fn clear_all_data(app: AppHandle) -> AppResult<()> {
    {
        let state = app.state::<AppState>();
        let conn = state.db.lock().await;
        db::clear_all_data(&conn)?;
    }
    let _ = app.emit("feeds-updated", 0);
    refresh_unread_surfaces(&app).await;
    Ok(())
}

// ─────────────────────────── network ───────────────────────────

/// Rebuild the HTTP client from the persisted proxy / timeout settings so the
/// change takes effect without an app restart.
#[tauri::command]
pub async fn apply_network_settings(state: State<'_, AppState>) -> AppResult<()> {
    let client = {
        // Pure settings read — use the read pool, not the writer lock.
        let conn = state.read().await;
        fetch::build_client_from_settings(&conn)
    };
    state.set_http(client);
    Ok(())
}

// ─────────────────────────── FreshRSS sync ───────────────────────────

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FreshRssStatus {
    connected: bool,
    url: Option<String>,
    /// Which GReader-compatible backend is connected: "freshrss" or
    /// "miniflux". Always present (defaults to "freshrss") so the UI never
    /// has to guess for older installs.
    provider: String,
}

#[tauri::command]
pub async fn freshrss_connect(
    app: AppHandle,
    url: String,
    username: String,
    password: String,
    provider: Option<String>,
) -> AppResult<()> {
    let state = app.state::<AppState>();
    {
        let conn = state.db.lock().await;
        if miniflux_rest::accounts::active_account(&conn)?.is_some() {
            return Err(AppError::code("restConflictLegacySync"));
        }
    }
    crate::sync::connect(&state.db, &state.http(), &url, &username, &password, provider.as_deref())
        .await
}

/// Background periodic timer for REST accounts: a lightweight state/membership
/// check at most every 45 minutes while the desktop app stays resident. The
/// scheduler only triggers when an enabled REST account opts into auto-sync;
/// explicit manual sync is always available via the commands below.
async fn miniflux_rest_flush(app: &AppHandle, account_id: &str) -> AppResult<usize> {
    let state = app.state::<AppState>();
    let http = state.http();
    // Never queue a foreground flush behind a long sync: the sync pipeline pumps
    // newly queued intents at each batch boundary itself. If the connection is
    // busy just return 0; the durable intent stays pending for that pump.
    let mut conn = match state.rest_db.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Ok(0),
    };
    miniflux_rest::service::flush(&mut *conn, http, account_id, &format!("desktop-{}", std::process::id())).await
}

/// Read-only auto-sync scheduler inputs for the background loop.
pub fn miniflux_rest_scheduler_due(conn: &rusqlite::Connection) -> Vec<miniflux_rest::accounts::RestAccount> {
    miniflux_rest::accounts::due_accounts(conn, now_unix_secs()).unwrap_or_default()
}

fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Background scheduled sync for one due REST account. Uses the dedicated
/// REST writer connection so the UI writer mutex is never held across network
/// waits; account-level DB lease prevents overlap with manual/GUI/CLI runs.
pub async fn miniflux_rest_run_scheduled(app: AppHandle, account_id: String) -> AppResult<miniflux_rest::sync::SyncReport> {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = state.rest_db.lock().await;
    miniflux_rest::service::run_scheduled_sync(&mut *conn, http, &account_id, &format!("scheduler-{}", std::process::id())).await
}

/// Background pending-outbox flush: uploads queued local intents and verifies
/// due ACKs for every enabled verified REST account.
pub async fn miniflux_rest_flush_due(app: AppHandle) -> usize {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = state.rest_db.lock().await;
    miniflux_rest::service::flush_due_accounts(&mut *conn, &http).await
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestCapabilitiesView {
    pub version: String,
    pub supported: bool,
    pub ids_endpoint: bool,
    pub fetch_content: bool,
    pub advisory_only: bool,
}

/// Test a REST endpoint/token without persisting anything.
#[tauri::command]
pub async fn miniflux_rest_test(url: String, token: String) -> AppResult<serde_json::Value> {
    let http = miniflux_rest::build_api_http_client(30, &std::env::var("PAPR_NET_PROXY").unwrap_or_default());
    let base = miniflux_rest::normalize_base_url(&url)?;
    let api = miniflux_rest::RestApi::new(http, &base, token.trim().to_string());
    let me = api.me().await.map_err(AppError::from)?;
    let caps = match api.version().await {
        Ok(v) => miniflux_rest::accounts::evaluate_capabilities(&v),
        Err(e) if matches!(e.kind, miniflux_rest::ApiErrorKind::NotFound | miniflux_rest::ApiErrorKind::Protocol) => {
            return Err(AppError::Other("restUnsupportedVersion: /v1/version unavailable or malformed".into()));
        }
        Err(e) => return Err(e.into()),
    };
    let supported = caps.supported && !caps.version.is_empty();
    Ok(serde_json::json!({
        "ok": supported,
        "username": me.username,
        "isAdmin": me.is_admin,
        "version": caps.version,
        "supported": supported,
        "advisoryOnly": caps.advisory_only,
        "idsEndpoint": caps.ids_endpoint,
        "fetchContent": caps.fetch_content,
        "alreadyConnected": {
            "version": caps.version,
        }
    }))
}

/// Verify identity, store the token only in the OS credential store, persist
/// the account transactionally, and return the account summary.
#[tauri::command]
pub async fn miniflux_rest_connect(app: AppHandle, url: String, token: String) -> AppResult<miniflux_rest::accounts::ConnectOutcome> {
    let state = app.state::<AppState>();
    // Probe identity/capabilities over the network without holding the DB lock;
    // only the persistence step takes the writer.
    let base = miniflux_rest::normalize_base_url(&url)?;
    let (me, caps) = miniflux_rest::accounts::probe_identity(&base, token.trim())
        .await
        .map_err(|e| AppError::Other(super_clean(&e.to_string())))?;
    if !caps.supported {
        return Err(AppError::Other(format!(
            "restUnsupportedVersion: {}",
            if caps.version.is_empty() { "unknown version" } else { &caps.version }
        )));
    }
    let conn = state.db.lock().await;
    let (acc, already_existed) = miniflux_rest::accounts::save_verified_account(&conn, &base, token.trim(), &me, &caps)?;
    Ok(miniflux_rest::accounts::ConnectOutcome {
        account_id: acc.account_id,
        base_url: acc.base_url,
        remote_user_id: acc.remote_user_id,
        remote_username: acc.remote_username,
        capabilities: caps,
        already_existed,
    })
}

fn super_clean(s: &str) -> String {
    // Probe errors are already mapped by probe_identity; keep a compact,
    // token-free diagnostic.
    miniflux_rest::redact_secrets(s)
}

#[tauri::command]
pub async fn miniflux_rest_status(app: AppHandle) -> AppResult<serde_json::Value> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    let st = miniflux_rest::service::status(&conn)?;
    let cache = state.temp_cache.lock().await.len();
    let mut v = serde_json::to_value(&st).map_err(|e| AppError::other(e.to_string()))?;
    if let Some(obj) = v.as_object_mut() {
        obj.insert("tempCacheEntries".into(), serde_json::json!(cache));
    }
    Ok(v)
}

#[tauri::command]
pub async fn miniflux_rest_sync(app: AppHandle, account_id: Option<String>) -> AppResult<serde_json::Value> {
    let state = app.state::<AppState>();
    let http = state.http();
    // Dedicated REST writer avoids blocking UI reads/writes during long syncs.
    // If another REST job owns the connection, report busy instead of hanging.
    let mut conn = match state.rest_db.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Err(AppError::code("restAccountBusy")),
    };
    let account = match account_id {
        Some(id) => id,
        None => miniflux_rest::accounts::active_account(&conn)?.map(|a| a.account_id).ok_or_else(|| AppError::code("restAccountNotFound"))?,
    };
    let rep = miniflux_rest::service::run_sync(&mut *conn, http, &account, &format!("desktop-{}", std::process::id())).await?;
    if let Some(reason) = rep.partial_reason.as_deref() {
        if reason.contains("paused") { return Err(AppError::code("restSyncPaused")); }
        if reason.contains("canceled") { return Err(AppError::code("restSyncCanceled")); }
    }
    serde_json::to_value(rep).map_err(|e| AppError::other(e.to_string()))
}

#[tauri::command]
pub async fn miniflux_rest_disconnect(app: AppHandle, account_id: String) -> AppResult<()> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    miniflux_rest::service::disconnect(&conn, &account_id)
}

#[tauri::command]
pub async fn miniflux_rest_set_auto_extract(app: AppHandle, account_id: String, enabled: bool) -> AppResult<()> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    miniflux_rest::accounts::set_auto_extract(&conn, &account_id, enabled)
}

#[tauri::command]
pub async fn miniflux_rest_reconcile(app: AppHandle, account_id: Option<String>) -> AppResult<serde_json::Value> {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = state.rest_db.lock().await;
    let account = match account_id {
        Some(id) => id,
        None => miniflux_rest::accounts::active_account(&conn)?.map(|a| a.account_id).ok_or_else(|| AppError::code("restAccountNotFound"))?,
    };
    // Explicit "check now": force state (lightweight ID diff with full
    // fallback), membership and the bounded history pass; reset their timers.
    miniflux_rest::accounts::request_full_validation(&conn, &account)?;
    let rep = miniflux_rest::service::run_sync(&mut *conn, http, &account, &format!("desktop-{}", std::process::id())).await?;
    serde_json::to_value(rep).map_err(|e| AppError::other(e.to_string()))
}

#[tauri::command]
pub async fn miniflux_rest_cleanup(app: AppHandle, account_id: String) -> AppResult<()> {
    let state = app.state::<AppState>();
    let mut conn = state.rest_db.lock().await;
    miniflux_rest::accounts::clear_account_data(&conn, &account_id)
}

#[tauri::command]
pub async fn miniflux_rest_set_auto_sync(app: AppHandle, account_id: String, enabled: bool, interval_min: Option<i64>) -> AppResult<miniflux_rest::accounts::RestAccount> {
    let state = app.state::<AppState>();
    let mut conn = state.rest_db.lock().await;
    miniflux_rest::accounts::set_auto_sync(&conn, &account_id, enabled, interval_min)
}

/// Refresh one REST-managed source: request the server to refresh that source,
/// then pull only that remote feed's entries without moving account cursors.
#[tauri::command]
pub async fn miniflux_rest_refresh_feed(app: AppHandle, feed_id: i64) -> AppResult<usize> {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = state.rest_db.lock().await;
    let (account, remote_feed_id): (String, i64) = conn.query_row(
        "SELECT account_id, remote_feed_id FROM miniflux_rest_feed_links WHERE local_feed_id = ?1",
        rusqlite::params![feed_id], |r| Ok((r.get(0)?, r.get(1)?)),
    ).map_err(|_| AppError::code("notRestFeed"))?;
    miniflux_rest::service::refresh_feed(&mut *conn, http, &account, remote_feed_id).await
}

/// Cooperative pause/resume for long REST jobs. The flag is observed at the
/// next batch boundary; resuming also makes the account immediately due.
#[tauri::command]
pub async fn miniflux_rest_set_sync_paused(app: AppHandle, account_id: String, paused: bool) -> AppResult<()> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    miniflux_rest::accounts::set_sync_paused(&conn, &account_id, paused)
}

/// Ask the active REST sync to stop after its current batch/page. It records
/// the run as canceled (not failed) and resets the cancel flag.
#[tauri::command]
pub async fn miniflux_rest_cancel_sync(app: AppHandle, account_id: String) -> AppResult<()> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    miniflux_rest::accounts::request_sync_cancel(&conn, &account_id)
}

/// Explicitly ask Miniflux to refresh every currently-bound source (source-side
/// network action, distinct from ordinary account sync). Errors are surfaced,
/// not silently converted into an "up to date" result.
#[tauri::command]
pub async fn miniflux_rest_refresh_sources(app: AppHandle) -> AppResult<usize> {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = match state.rest_db.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Err(AppError::code("restAccountBusy")),
    };
    let links: Vec<(String, i64)> = {
        let mut stmt = conn.prepare(
            "SELECT fl.account_id, fl.remote_feed_id FROM miniflux_rest_feed_links fl
             JOIN miniflux_rest_accounts a ON a.account_id = fl.account_id
             WHERE a.enabled = 1 AND a.auth_state = 'ok' AND fl.remote_state = 'present'",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<Vec<_>, _>>()?;
        rows
    };
    let mut total = 0usize;
    let mut failures = Vec::new();
    for (account, remote_feed_id) in links {
        match miniflux_rest::service::refresh_feed(&mut *conn, http.clone(), &account, remote_feed_id).await {
            Ok(n) => total += n,
            Err(e) => failures.push(format!("feed {remote_feed_id}: {e}")),
        }
    }
    if !failures.is_empty() {
        return Err(AppError::Other(format!("restRefreshFailed: {}", failures.join("; "))));
    }
    Ok(total)
}

/// Diagnostics and management data for the REST settings panel: conflicts with
/// their local article id/title, archived entries available for cleanup, recent
/// sync runs, and the tunable sync budgets.
#[tauri::command]
pub async fn miniflux_rest_diagnostics(app: AppHandle) -> AppResult<serde_json::Value> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    let mut conflicts: Vec<serde_json::Value> = Vec::new();
    let mut conflict_count = 0i64;
    for acc in miniflux_rest::accounts::list_accounts(&conn)? {
        for intent in miniflux_rest::states::list_intents(&conn, &acc.account_id)? {
            if !matches!(intent.delivery_state.as_str(), "diverged" | "paused" | "paused_uncertain") { continue; }
            conflict_count += 1;
            let article_id: Option<i64> = conn.query_row(
                "SELECT local_article_id FROM miniflux_rest_entry_links WHERE account_id = ?1 AND remote_entry_id = ?2",
                rusqlite::params![acc.account_id, intent.remote_entry_id], |r| r.get(0),
            ).ok().flatten();
            let title: Option<String> = match article_id {
                Some(aid) => conn.query_row("SELECT title FROM articles WHERE id = ?1", rusqlite::params![aid], |r| r.get(0)).ok(),
                None => None,
            };
            let mut v = serde_json::to_value(&intent).map_err(|e| AppError::other(e.to_string()))?;
            if let Some(obj) = v.as_object_mut() {
                obj.insert("articleId".into(), serde_json::json!(article_id));
                obj.insert("articleTitle".into(), serde_json::json!(title));
            }
            conflicts.push(v);
        }
    }
    let archived_count: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_entry_links WHERE visibility_state = 'archived'", [], |r| r.get(0)).unwrap_or(0);
    let archived: Vec<serde_json::Value> = {
        let mut stmt = conn.prepare(
            "SELECT a.id, a.title, f.title, l.remote_entry_id, l.last_verified_at, a.published_at
               FROM miniflux_rest_entry_links l
               JOIN articles a ON a.id = l.local_article_id
               JOIN feeds f ON f.id = a.feed_id
              WHERE l.visibility_state = 'archived'
              ORDER BY a.published_at DESC LIMIT 50",
        )?;
        let rows = stmt.query_map([], |r| Ok(serde_json::json!({
            "articleId": r.get::<_, i64>(0)?,
            "title": r.get::<_, String>(1)?,
            "feedTitle": r.get::<_, String>(2)?,
            "remoteEntryId": r.get::<_, i64>(3)?,
            "lastVerifiedAt": r.get::<_, Option<String>>(4)?,
            "publishedAt": r.get::<_, Option<String>>(5)?,
        })))?.collect::<Result<Vec<_>, _>>()?;
        rows
    };
    let recent_runs: Vec<serde_json::Value> = {
        let mut stmt = conn.prepare(
            "SELECT run_id, kind, state, counts_json, started_at, finished_at, safe_error
               FROM miniflux_rest_sync_runs ORDER BY run_id DESC LIMIT 8",
        )?;
        let rows = stmt.query_map([], |r| Ok(serde_json::json!({
            "runId": r.get::<_, i64>(0)?,
            "kind": r.get::<_, String>(1)?,
            "state": r.get::<_, String>(2)?,
            "countsJson": r.get::<_, String>(3)?,
            "startedAt": r.get::<_, String>(4)?,
            "finishedAt": r.get::<_, Option<String>>(5)?,
            "safeError": r.get::<_, Option<String>>(6)?,
        })))?.collect::<Result<Vec<_>, _>>()?;
        rows
    };
    let int_setting = |key: &str, default: i64| -> i64 {
        crate::db::get_setting(&conn, key).ok().flatten().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(default)
    };
    let (sync_paused, sync_cancel_pending) = match miniflux_rest::accounts::active_account(&conn)? {
        Some(acc) => miniflux_rest::accounts::sync_control_flags(&conn, &acc.account_id).unwrap_or((false, false)),
        None => (false, false),
    };
    Ok(serde_json::json!({
        "paused": sync_paused,
        "cancelPending": sync_cancel_pending,
        "conflictCount": conflict_count,
        "conflicts": conflicts,
        "archivedCount": archived_count,
        "archived": archived,
        "recentRuns": recent_runs,
        "settings": {
            "stateReconcileIntervalMin": int_setting("rest_state_reconcile_interval_min", 45).clamp(5, 1440),
            "historyDailyBudget": int_setting("rest_history_daily_budget", 2000).clamp(0, 20000),
            "historyRecheckIntervalMin": int_setting("rest_history_recheck_interval_min", 15).clamp(1, 1440),
            "historyRecheckPerRun": int_setting("rest_history_recheck_per_run", 200).clamp(0, 2000),
        }
    }))
}

/// Explicit local cleanup of one archived REST article (protected content is
/// rejected by the repository). Keeps the remote identity row for re-import.
#[tauri::command]
pub async fn miniflux_rest_cleanup_archived_entry(app: AppHandle, article_id: i64) -> AppResult<()> {
    let state = app.state::<AppState>();
    let mut conn = state.rest_db.lock().await;
    match miniflux_rest::states::route_for_article(&conn, article_id)? {
        miniflux_rest::states::StateRoute::Rest { account_id, remote_entry_id, .. } => {
            miniflux_rest::repository::cleanup_archived_entry(&conn, &account_id, remote_entry_id)
        }
        _ => Err(AppError::code("notRestArticle")),
    }
}

#[tauri::command]
pub async fn miniflux_rest_update_content(app: AppHandle, article_id: i64) -> AppResult<bool> {
    let state = app.state::<AppState>();
    let http = state.http();
    let mut conn = state.rest_db.lock().await;
    match miniflux_rest::states::route_for_article(&conn, article_id)? {
        miniflux_rest::states::StateRoute::Rest { account_id, remote_entry_id, .. } => {
            miniflux_rest::service::update_content(&mut *conn, http, &account_id, remote_entry_id).await
        }
        miniflux_rest::states::StateRoute::Local { .. } => Err(AppError::code("notRestArticle")),
    }
}

/// Resolve a state conflict for a REST article explicitly (never automatic).
#[tauri::command]
pub async fn miniflux_rest_resolve_conflict(app: AppHandle, article_id: i64, field: String, decision: String) -> AppResult<()> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    match miniflux_rest::states::route_for_article(&conn, article_id)? {
        miniflux_rest::states::StateRoute::Rest { account_id, remote_entry_id, .. } => {
            miniflux_rest::states::resolve_conflict(&conn, &account_id, remote_entry_id, &field, &decision)
        }
        _ => Err(AppError::code("notRestArticle")),
    }
}

/// List rest articles' current outbox intents/conflicts for UI diagnostics.
#[tauri::command]
pub async fn miniflux_rest_conflicts(app: AppHandle) -> AppResult<serde_json::Value> {
    let state = app.state::<AppState>();
    let conn = state.db.lock().await;
    let mut rows = Vec::new();
    for acc in miniflux_rest::accounts::list_accounts(&conn)? {
        for intent in miniflux_rest::states::list_intents(&conn, &acc.account_id)? {
            if matches!(intent.delivery_state.as_str(), "diverged" | "paused" | "paused_uncertain" | "acknowledged") {
                rows.push(intent);
            }
        }
    }
    serde_json::to_value(rows).map_err(|e| AppError::other(e.to_string()))
}


#[tauri::command]
pub async fn freshrss_disconnect(app: AppHandle) -> AppResult<()> {
    crate::sync::disconnect(&app.state::<AppState>().db).await
}

#[tauri::command]
pub async fn freshrss_status(app: AppHandle) -> AppResult<FreshRssStatus> {
    let info = crate::sync::connected_url(&app.state::<AppState>().db).await?;
    let (url, provider) = match info {
        Some((u, p)) => (Some(u), p),
        None => (None, "freshrss".to_string()),
    };
    Ok(FreshRssStatus {
        connected: url.is_some(),
        url,
        provider,
    })
}

/// Run a full FreshRSS sync now; returns the number of reconciled articles.
#[tauri::command]
pub async fn freshrss_sync(app: AppHandle) -> AppResult<usize> {
    let n = {
        let state = app.state::<AppState>();
        crate::sync::sync_now(&state.db, &state.http()).await?
    };
    let _ = app.emit("feeds-updated", 0);
    refresh_unread_surfaces(&app).await;
    Ok(n)
}

/// Rebuild the tray menu — used after a language change.
#[tauri::command]
pub async fn refresh_tray(app: AppHandle) -> AppResult<()> {
    crate::tray::refresh(&app).await;
    Ok(())
}

/// Drain a `papr://subscribe` URL that was delivered before the webview could
/// receive the `deep-link-subscribe` event (a cold-start launch). The frontend
/// calls this once on mount; returns `None` when there is nothing pending.
#[tauri::command]
pub async fn take_pending_deep_link(state: State<'_, AppState>) -> AppResult<Option<String>> {
    Ok(state.take_pending_deep_link())
}

// ─────────────────────────── tags ───────────────────────────

#[tauri::command]
pub async fn list_tags(state: State<'_, AppState>) -> AppResult<Vec<Tag>> {
    let conn = state.read().await;
    db::list_tags(&conn)
}

#[tauri::command]
pub async fn create_tag(state: State<'_, AppState>, name: String) -> AppResult<i64> {
    let name = name.trim();
    if name.is_empty() {
        return Err(AppError::code("emptyTagName"));
    }
    let conn = state.db.lock().await;
    db::create_tag(&conn, name)
}

#[tauri::command]
pub async fn rename_tag(state: State<'_, AppState>, id: i64, name: String) -> AppResult<()> {
    let name = name.trim();
    if name.is_empty() {
        return Err(AppError::code("emptyTagName"));
    }
    let conn = state.db.lock().await;
    db::rename_tag(&conn, id, name)
}

#[tauri::command]
pub async fn set_tag_color(
    state: State<'_, AppState>,
    id: i64,
    color: String,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_tag_color(&conn, id, &color)
}

#[tauri::command]
pub async fn delete_tag(state: State<'_, AppState>, id: i64) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_tag(&conn, id)
}

/// Attach or detach a tag from one article.
#[tauri::command]
pub async fn set_article_tag(
    state: State<'_, AppState>,
    article_id: i64,
    tag_id: i64,
    on: bool,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_article_tag(&conn, article_id, tag_id, on)
}

// ─────────────────────────── filter rules ───────────────────────────

#[tauri::command]
pub async fn list_rules(state: State<'_, AppState>) -> AppResult<Vec<Rule>> {
    let conn = state.read().await;
    db::list_rules(&conn)
}

#[tauri::command]
pub async fn create_rule(
    state: State<'_, AppState>,
    name: String,
    feed_id: Option<i64>,
    field: String,
    query: String,
    action: String,
) -> AppResult<i64> {
    if query.trim().is_empty() {
        return Err(AppError::code("emptyRuleQuery"));
    }
    let conn = state.db.lock().await;
    db::create_rule(&conn, name.trim(), feed_id, &field, query.trim(), &action)
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
pub async fn update_rule(
    state: State<'_, AppState>,
    id: i64,
    name: String,
    enabled: bool,
    feed_id: Option<i64>,
    field: String,
    query: String,
    action: String,
) -> AppResult<()> {
    if query.trim().is_empty() {
        return Err(AppError::code("emptyRuleQuery"));
    }
    let conn = state.db.lock().await;
    db::update_rule(&conn, id, name.trim(), enabled, feed_id, &field, query.trim(), &action)
}

#[tauri::command]
pub async fn delete_rule(state: State<'_, AppState>, id: i64) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_rule(&conn, id)
}

/// Apply a rule's action to the already-stored articles it matches and return
/// how many were acted on. The frontend calls this right after saving a rule so
/// an enabled rule affects the existing backlog, not just future articles. A
/// `skip` rule deletes its matches, so the UI confirms before invoking this.
#[tauri::command]
pub async fn apply_rule_to_existing(
    state: State<'_, AppState>,
    feed_id: Option<i64>,
    field: String,
    query: String,
    action: String,
) -> AppResult<usize> {
    if query.trim().is_empty() {
        return Err(AppError::code("emptyRuleQuery"));
    }
    let conn = state.db.lock().await;
    db::apply_rule_to_existing(&conn, feed_id, &field, query.trim(), &action)
}

/// Persist a reordered tag list (ids in the new display order).
#[tauri::command]
pub async fn reorder_tags(state: State<'_, AppState>, ids: Vec<i64>) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::reorder_tags(&conn, &ids)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RulePreview {
    count: i64,
    samples: Vec<String>,
}

/// Dry-run a draft rule against already-stored articles.
#[tauri::command]
pub async fn preview_rule(
    state: State<'_, AppState>,
    feed_id: Option<i64>,
    field: String,
    query: String,
) -> AppResult<RulePreview> {
    let conn = state.read().await;
    let (count, samples) = db::preview_rule(&conn, feed_id, &field, query.trim())?;
    Ok(RulePreview { count, samples })
}

// ─────────────────────────── newsletter sources ───────────────────────────

/// A configured email-newsletter source, as shown in the UI (no password).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NewsletterSource {
    feed_id: i64,
    title: String,
    host: String,
    port: u16,
    username: String,
    folder: String,
}

/// Payload for `add_newsletter_source` — the IMAP mailbox to start polling.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewsletterInput {
    /// A display name for the source (falls back to the username).
    pub title: Option<String>,
    pub host: String,
    pub port: u16,
    pub username: String,
    /// IMAP app-password / token. Stored in the local DB only.
    pub password: String,
    /// Mailbox to poll, e.g. `INBOX` or `Newsletters`.
    pub folder: String,
}

/// Add an email-newsletter source. Verifies the IMAP credentials by polling
/// the mailbox once, ingests whatever it finds, and persists the source so the
/// background scheduler keeps polling it. Backed by a `feeds` row plus an
/// entry in `newsletter_sources` (see migration #10).
#[tauri::command]
pub async fn add_newsletter_source(
    state: State<'_, AppState>,
    input: NewsletterInput,
) -> AppResult<Feed> {
    let cfg = NewsletterConfig {
        host: input.host.trim().to_string(),
        port: input.port,
        username: input.username.trim().to_string(),
        password: input.password.clone(),
        folder: {
            let f = input.folder.trim();
            if f.is_empty() { "INBOX".to_string() } else { f.to_string() }
        },
    };
    if cfg.host.is_empty() || cfg.username.is_empty() || cfg.password.is_empty() {
        return Err(AppError::code("newsletterMissingFields"));
    }
    let feed_url = newsletter::synthetic_feed_url(&cfg);
    let title = input
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(String::from)
        .unwrap_or_else(|| cfg.username.clone());

    // Reject a duplicate mailbox before doing the (slow) IMAP round-trip.
    {
        let conn = state.read().await;
        if db::find_feed_by_url(&conn, &feed_url)?.is_some() {
            return Err(AppError::code("alreadySubscribed"));
        }
    }

    // Verify the credentials by actually connecting. The `imap` crate is
    // blocking, so the connection runs on the blocking pool — and it has no
    // per-operation timeout, so a server that completes the TCP/TLS handshake
    // but then stalls mid-command would block this command forever (the Add
    // dialog spinner never resolves, the blocking worker thread is leaked).
    // Bound the whole probe with the same wall-clock cap the scheduler's
    // background poll uses, so a wedged mailbox degrades to a clean error.
    let probe_cfg = cfg.clone();
    let messages = match tokio::time::timeout(
        std::time::Duration::from_secs(scheduler::NEWSLETTER_POLL_TIMEOUT_SECS),
        tokio::task::spawn_blocking(move || newsletter::fetch_recent(&probe_cfg, 30)),
    )
    .await
    {
        Ok(joined) => joined
            .map_err(|e| AppError::other(format!("newsletter poll task: {e}")))??,
        Err(_) => return Err(AppError::code("newsletterPollTimeout")),
    };

    // Persist the source, then ingest the messages just fetched.
    let conn = state.db.lock().await;
    let feed_id = db::insert_newsletter_source(&conn, &feed_url, &title, &cfg)?;
    let rules = db::active_rules(&conn).unwrap_or_default();
    // `upsert_article` returns `true` only for genuinely new *unread* rows, so
    // articles a `read` rule pre-marked read are correctly excluded from the
    // returned `unread_count` (matching the sidebar's `list_feeds` count).
    let mut unread = 0i64;
    for raw in &messages {
        if let Some(parsed) = newsletter::email_to_article(raw) {
            if db::upsert_article(&conn, feed_id, &parsed.article, false, &rules)? {
                unread += 1;
            }
        }
    }
    // Record that the mailbox was just polled. The IMAP fetch above is a
    // genuine, successful refresh of this source — without this the feed's
    // `last_fetched_at` stays NULL and the sidebar reads it as "never
    // refreshed" until the next scheduler tick (up to the refresh interval
    // away). Mirrors `touch_feed` in `scheduler::poll_newsletters` for the
    // background poll, and the same handling `add_feed` applies.
    let _ = db::touch_feed(&conn, feed_id);
    let last_fetched_at = db::feed_last_fetched(&conn, feed_id).ok().flatten();
    drop(conn);

    Ok(Feed {
        id: feed_id,
        feed_url,
        site_url: None,
        title,
        description: None,
        favicon_url: None,
        folder_id: None,
        source_type: SourceType::Newsletter.as_str().to_string(),
        last_fetched_at,
        fetch_error: None,
        unread_count: unread,
        refresh_interval_min: None,
        auto_translate: false,
        open_mode: None,
    })
}

/// Every configured newsletter source (passwords omitted).
#[tauri::command]
pub async fn list_newsletter_sources(
    state: State<'_, AppState>,
) -> AppResult<Vec<NewsletterSource>> {
    let conn = state.read().await;
    Ok(db::list_newsletter_sources(&conn)?
        .into_iter()
        .map(|r| NewsletterSource {
            feed_id: r.feed_id,
            title: r.title,
            host: r.host,
            port: r.port,
            username: r.username,
            folder: r.folder,
        })
        .collect())
}

/// Remove a newsletter source and all of its ingested articles.
#[tauri::command]
pub async fn remove_newsletter_source(
    state: State<'_, AppState>,
    feed_id: i64,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_newsletter_source(&conn, feed_id)
}

// ─────────────────────────── highlights (F7) ───────────────────────────

/// Create a highlight on an article. The frontend supplies the quote plus its
/// anchoring context (prefix / suffix window and the plain-text offset).
#[tauri::command]
#[allow(clippy::too_many_arguments)]
pub async fn create_highlight(
    state: State<'_, AppState>,
    article_id: i64,
    quote: String,
    prefix: String,
    suffix: String,
    text_offset: i64,
    color: String,
    note: String,
) -> AppResult<i64> {
    if quote.trim().is_empty() {
        return Err(AppError::code("emptyHighlight"));
    }
    let conn = state.db.lock().await;
    db::insert_highlight(
        &conn,
        &db::NewHighlight {
            article_id,
            quote: &quote,
            prefix: &prefix,
            suffix: &suffix,
            text_offset,
            color: &color,
            note: &note,
        },
    )
}

/// Every highlight on one article, in reading order.
#[tauri::command]
pub async fn list_highlights(
    state: State<'_, AppState>,
    article_id: i64,
) -> AppResult<Vec<Highlight>> {
    let conn = state.read().await;
    db::list_highlights(&conn, article_id)
}

/// Every highlight across all articles — for the Highlights browser.
#[tauri::command]
pub async fn list_all_highlights(state: State<'_, AppState>) -> AppResult<Vec<Highlight>> {
    let conn = state.read().await;
    db::list_all_highlights(&conn)
}

/// Replace a highlight's note (an empty string clears it).
#[tauri::command]
pub async fn update_highlight_note(
    state: State<'_, AppState>,
    id: i64,
    note: String,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::update_highlight_note(&conn, id, &note)
}

/// Change a highlight's colour (a palette key).
#[tauri::command]
pub async fn set_highlight_color(
    state: State<'_, AppState>,
    id: i64,
    color: String,
) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::set_highlight_color(&conn, id, &color)
}

#[tauri::command]
pub async fn delete_highlight(state: State<'_, AppState>, id: i64) -> AppResult<()> {
    let conn = state.db.lock().await;
    db::delete_highlight(&conn, id)
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- preview-translation helpers: the plain-text round-trip the list uses ---

    #[test]
    fn escape_preview_text_escapes_markup_sensitive_chars() {
        assert_eq!(
            escape_preview_text(r#"A & B < C > "D""#),
            "A &amp; B &lt; C &gt; &quot;D&quot;",
        );
    }

    #[test]
    fn preview_html_escaping_survives_a_bracket_in_the_title() {
        // A title like "Rust <T>: generics" must not inject a stray tag: after
        // escaping and re-parsing, the fragment is still exactly one h1 + one p,
        // and the text extracted back out matches the source verbatim.
        let html = preview_translation_html("Rust <T>: generics", "a & b");
        assert_eq!(text_for_selector(&html, "h1"), "Rust <T>: generics");
        assert_eq!(text_for_selector(&html, "p"), "a & b");
    }

    #[test]
    fn text_for_selector_extracts_and_collapses_whitespace() {
        let frag = "<h1>  Hello   world </h1><p>one\n two</p>";
        assert_eq!(text_for_selector(frag, "h1"), "Hello world");
        assert_eq!(text_for_selector(frag, "p"), "one two");
    }

    #[test]
    fn text_for_selector_returns_empty_when_the_tag_is_absent() {
        assert_eq!(text_for_selector("<p>body only</p>", "h1"), "");
    }

    // --- referer_candidates: the Referer fallback chain for image fetches. ---

    #[test]
    fn referer_candidates_tries_bare_then_origin_then_page() {
        // Order matters: no Referer defeats blacklist-style protection
        // (*.sinaimg.cn), the image's own origin satisfies hosts that demand a
        // Referer be present (cdnfile.sspai.com), and the article URL is what
        // a strict whitelist CDN expects.
        let got = referer_candidates(
            "https://cdnfile.sspai.com/2025/a.png?imageMogr2/thumbnail",
            Some("https://sspai.com/post/110992"),
        );
        assert_eq!(
            got,
            vec![
                None,
                Some("https://cdnfile.sspai.com/".to_string()),
                Some("https://sspai.com/post/110992".to_string()),
            ]
        );
    }

    #[test]
    fn referer_candidates_without_page_url() {
        let got = referer_candidates("https://wx1.sinaimg.cn/large/a.jpg", None);
        assert_eq!(got, vec![None, Some("https://wx1.sinaimg.cn/".to_string())]);
    }

    #[test]
    fn referer_candidates_skips_non_http_page_url() {
        // A feed can ship anything as the article link; only an http(s) URL
        // is a plausible Referer.
        let got = referer_candidates("https://ex.com/a.png", Some("mailto:editor@ex.com"));
        assert_eq!(got, vec![None, Some("https://ex.com/".to_string())]);
    }

    #[test]
    fn referer_candidates_dedupes_page_equal_to_origin() {
        // Article link identical to the image origin would be a wasted retry.
        let got = referer_candidates("https://ex.com/a.png", Some("https://ex.com/"));
        assert_eq!(got, vec![None, Some("https://ex.com/".to_string())]);
    }
}
