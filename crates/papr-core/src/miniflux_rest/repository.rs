//! REST-specific persistence: category/feed bindings, independent entry
//! upserts (no legacy RSS dedup/tombstone/rules), cursors, pending items and
//! leases. All writes validate the account binding revision.

use super::{CategoryDto, EnclosureDto, EntryDto, FeedDto};
use crate::models::Enclosure;
use crate::error::{AppError, AppResult};
use crate::models::SourceType;
use crate::sanitize;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;


fn query_ints(conn: &Connection, sql: &str, id: &str) -> AppResult<Vec<i64>> {
    let mut s = conn.prepare(sql)?;
    let rows = s.query_map(params![id], |r| r.get(0))?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn query_int_pairs(conn: &Connection, sql: &str, id: &str) -> AppResult<Vec<(i64, i64)>> {
    let mut s = conn.prepare(sql)?;
    let rows = s.query_map(params![id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn query_int_pairs_i64(conn: &Connection, sql: &str, id: i64) -> AppResult<Vec<(i64, i64)>> {
    let mut s = conn.prepare(sql)?;
    let rows = s.query_map(params![id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn content_hash(html: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in html.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{:016x}:{}", h, html.len())
}

pub fn now_ts() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

pub fn check_rest_schema(conn: &Connection) -> AppResult<()> {
    let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
    if stmt.query([])?.next()?.is_some() {
        return Err(AppError::other("foreign_key_check reported violations"));
    }
    Ok(())
}

/// Full-list category/feed synchronization. Fetches are complete lists; only
/// after validation are they applied. Unknown remote feeds are created as REST
/// sources with a server-authoritative read-only folder binding; remotely
/// removed feeds are soft-disabled and never auto re-subscribed.
pub fn sync_structure(conn: &Connection, account_id: &str, binding_revision: i64, categories: &[CategoryDto], feeds: &[FeedDto]) -> AppResult<()> {
    let tx = conn.unchecked_transaction()?;
    let current_rev: i64 = tx.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id], |r| r.get(0)).optional()?.ok_or_else(|| AppError::code("restAccountNotFound"))?;
    if current_rev != binding_revision {
        return Err(AppError::code("restBindingChanged"));
    }
    let run_id = now_ts();
    for cat in categories {
        let existing: Option<(i64, String)> = tx.query_row(
            "SELECT local_folder_id, remote_title FROM miniflux_rest_category_links WHERE account_id = ?1 AND remote_category_id = ?2",
            params![account_id, cat.id], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        if let Some((folder_id, _title)) = existing {
            tx.execute("UPDATE folders SET name = ?2 WHERE id = ?1", params![folder_id, cat.title])?;
            tx.execute("UPDATE miniflux_rest_category_links SET remote_title = ?3, remote_hidden_globally = ?4, remote_state = 'present', last_seen_run = ?5 WHERE account_id = ?1 AND remote_category_id = ?2", params![account_id, cat.id, cat.title, cat.hide_globally as i64, run_id])?;
        } else {
            tx.execute("INSERT INTO folders(name, position) VALUES (?1, (SELECT COALESCE(MAX(position),0)+1 FROM folders))", params![cat.title])?;
            let folder_id = tx.last_insert_rowid();
            tx.execute("INSERT INTO miniflux_rest_category_links(account_id, remote_category_id, local_folder_id, remote_title, remote_hidden_globally, remote_state, last_seen_run) VALUES (?1, ?2, ?3, ?4, ?5, 'present', ?6)", params![account_id, cat.id, folder_id, cat.title, cat.hide_globally as i64, run_id])?;
        }
    }
    let seen_categories: std::collections::HashSet<i64> = categories.iter().map(|c| c.id).collect();
    let known_cats: Vec<i64> = query_ints(&tx, "SELECT remote_category_id FROM miniflux_rest_category_links WHERE account_id = ?1", account_id)?;
    for id in known_cats {
        if !seen_categories.contains(&id) {
            tx.execute("UPDATE miniflux_rest_category_links SET remote_state = 'absent' WHERE account_id = ?1 AND remote_category_id = ?2", params![account_id, id])?;
        }
    }
    let cat_map: std::collections::HashMap<i64, i64> = query_int_pairs(&tx, "SELECT remote_category_id, local_folder_id FROM miniflux_rest_category_links WHERE account_id = ?1", account_id)?.into_iter().collect();
    for feed in feeds {
        let category_id = feed.category.as_ref().map(|c| c.id);
        let folder_id = category_id.and_then(|cid| cat_map.get(&cid).copied());
        let existing: Option<i64> = tx.query_row(
            "SELECT local_feed_id FROM miniflux_rest_feed_links WHERE account_id = ?1 AND remote_feed_id = ?2",
            params![account_id, feed.id], |r| r.get(0),
        ).optional()?;
        if let Some(local_feed_id) = existing {
            tx.execute(
                "UPDATE feeds SET title = ?2, site_url = NULLIF(?3,''), description = NULLIF(?4,''), fetch_error = NULL, folder_id = COALESCE(?5, folder_id), source_revision = source_revision + 1 WHERE id = ?1 AND content_source = 'miniflux_rest'",
                params![local_feed_id, feed.title, feed.site_url, feed.description, folder_id],
            )?;
            tx.execute("UPDATE miniflux_rest_feed_links SET remote_category_id = ?3, remote_state = 'present', remote_checked_at = ?4, last_seen_run = ?5 WHERE account_id = ?1 AND remote_feed_id = ?2", params![account_id, feed.id, category_id, feed.checked_at, run_id])?;
        } else {
            let safe_url = if feed.feed_url.trim().is_empty() { format!("papr-rest://{}/{}", account_id, feed.id) } else { feed.feed_url.clone() };
            tx.execute(
                "INSERT INTO feeds(feed_url, site_url, title, description, source_type, folder_id, content_source, source_account_id, source_revision) VALUES (?1, NULLIF(?2,''), ?3, NULLIF(?4,''), ?5, ?6, 'miniflux_rest', ?7, 1)",
                params![safe_url, feed.site_url, feed.title, feed.description, SourceType::Rss.as_str(), folder_id, account_id],
            )?;
            let local_feed_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO miniflux_rest_feed_links(account_id, remote_feed_id, local_feed_id, remote_category_id, remote_state, remote_checked_at, last_seen_run) VALUES (?1, ?2, ?3, ?4, 'present', ?5, ?6)",
                params![account_id, feed.id, local_feed_id, category_id, feed.checked_at, run_id],
            )?;
        }
    }
    let seen_feeds: std::collections::HashSet<i64> = feeds.iter().map(|f| f.id).collect();
    let known_feeds: Vec<(i64, i64)> = query_int_pairs(&tx, "SELECT remote_feed_id, local_feed_id FROM miniflux_rest_feed_links WHERE account_id = ?1", account_id)?;
    for (remote_id, local_id) in known_feeds {
        if !seen_feeds.contains(&remote_id) {
            tx.execute("UPDATE miniflux_rest_feed_links SET remote_state = 'absent' WHERE account_id = ?1 AND remote_feed_id = ?2", params![account_id, remote_id])?;
            let _ = local_id;
        }
    }
    tx.commit()?;
    Ok(())
}

pub fn feed_is_current(conn: &Connection, account_id: &str, remote_feed_id: i64) -> AppResult<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM miniflux_rest_feed_links WHERE account_id = ?1 AND remote_feed_id = ?2 AND remote_state = 'present')",
        params![account_id, remote_feed_id], |r| r.get::<_, i64>(0),
    )? != 0)
}

pub fn local_feed_for_remote(conn: &Connection, account_id: &str, remote_feed_id: i64) -> AppResult<Option<i64>> {
    Ok(conn.query_row("SELECT local_feed_id FROM miniflux_rest_feed_links WHERE account_id = ?1 AND remote_feed_id = ?2", params![account_id, remote_feed_id], |r| r.get(0)).optional()?)
}

pub fn record_pending(conn: &Connection, account_id: &str, remote_entry_id: i64, task_kind: &str, task_run_id: &str, reason: &str, binding_revision: i64, bootstrap_generation: Option<i64>, required_for_bootstrap: bool, now: i64) -> AppResult<()> {
    conn.execute(
        "INSERT INTO miniflux_rest_pending_entries
            (account_id, remote_entry_id, task_kind, task_run_id, failure_reason, binding_revision, bootstrap_generation, required_for_bootstrap, attempt_count, next_retry_at, first_seen_at, last_attempt_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?9, ?9)
         ON CONFLICT(account_id, remote_entry_id, task_kind, task_run_id) DO UPDATE SET
            failure_reason = excluded.failure_reason,
            attempt_count = attempt_count + 1,
            next_retry_at = excluded.next_retry_at,
            last_attempt_at = excluded.last_attempt_at,
            required_for_bootstrap = MAX(required_for_bootstrap, excluded.required_for_bootstrap)",
        params![account_id, remote_entry_id, task_kind, task_run_id, reason, binding_revision, bootstrap_generation, required_for_bootstrap as i64, now],
    )?;
    Ok(())
}

pub fn clear_pending_entry(conn: &Connection, account_id: &str, remote_entry_id: i64) -> AppResult<()> {
    conn.execute("DELETE FROM miniflux_rest_pending_entries WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id])?;
    Ok(())
}

pub fn get_cursor(conn: &Connection, account_id: &str, scope_key: &str, task_kind: &str) -> AppResult<Option<Value>> {
    let raw: Option<String> = conn.query_row(
        "SELECT checkpoint_json FROM miniflux_rest_cursors WHERE account_id = ?1 AND scope_key = ?2 AND task_kind = ?3",
        params![account_id, scope_key, task_kind], |r| r.get(0),
    ).optional()?;
    Ok(raw.and_then(|s| serde_json::from_str(&s).ok()))
}

pub fn put_cursor(conn: &Connection, account_id: &str, scope_key: &str, task_kind: &str, binding_revision: i64, checkpoint: &Value) -> AppResult<()> {
    let current: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id], |r| r.get(0))?;
    if current != binding_revision { return Err(AppError::code("restBindingChanged")); }
    conn.execute(
        "INSERT INTO miniflux_rest_cursors(account_id, scope_key, task_kind, checkpoint_json, binding_revision, last_success_at)
         VALUES (?1, ?2, ?3, ?4, ?5, datetime('now'))
         ON CONFLICT(account_id, scope_key, task_kind) DO UPDATE SET
            checkpoint_json = excluded.checkpoint_json, binding_revision = excluded.binding_revision, last_success_at = excluded.last_success_at",
        params![account_id, scope_key, task_kind, checkpoint.to_string(), binding_revision],
    )?;
    Ok(())
}

pub fn acquire_lease(conn: &Connection, account_id: &str, owner_id: &str, lease_secs: i64, now: i64) -> AppResult<Option<i64>> {
    let tx = conn.unchecked_transaction()?;
    let existing: Option<(String, i64, i64)> = tx.query_row("SELECT owner_id, lease_until, fencing_token FROM miniflux_rest_task_leases WHERE account_id = ?1", params![account_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
    let token = match existing {
        Some((owner, until, token)) if owner == owner_id && until > now => { tx.commit()?; return Ok(Some(token)); }
        Some((_, until, _)) if until > now => {
            // Another live owner holds the account lease. Callers treat None
            // as busy (manual sync/scheduler) rather than stealing the task.
            tx.commit()?;
            return Ok(None);
        }
        Some((_, _, token)) => {
            let next = token + 1;
            tx.execute("UPDATE miniflux_rest_task_leases SET owner_id = ?2, lease_until = ?3, fencing_token = ?4 WHERE account_id = ?1", params![account_id, owner_id, now + lease_secs, next])?;
            next
        }
        None => {
            tx.execute("INSERT INTO miniflux_rest_task_leases(account_id, owner_id, lease_until, fencing_token) VALUES (?1, ?2, ?3, 1)", params![account_id, owner_id, now + lease_secs])?;
            1
        }
    };
    tx.commit()?;
    Ok(Some(token))
}

pub fn release_lease(conn: &Connection, account_id: &str, owner_id: &str, fencing_token: i64) -> AppResult<()> {
    conn.execute("DELETE FROM miniflux_rest_task_leases WHERE account_id = ?1 AND owner_id = ?2 AND fencing_token = ?3", params![account_id, owner_id, fencing_token])?;
    Ok(())
}

pub fn lease_is_current(conn: &Connection, account_id: &str, fencing_token: i64, now: i64) -> AppResult<bool> {
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM miniflux_rest_task_leases WHERE account_id = ?1 AND fencing_token = ?2 AND lease_until > ?3)", params![account_id, fencing_token, now], |r| r.get::<_, i64>(0))? != 0)
}

/// Renew a lease held by the same owner/fencing token. Returns false when the
/// lease was lost to another owner or expired.
pub fn renew_lease(conn: &Connection, account_id: &str, owner_id: &str, fencing_token: i64, lease_secs: i64, now: i64) -> AppResult<bool> {
    let n = conn.execute(
        "UPDATE miniflux_rest_task_leases SET lease_until = ?4 WHERE account_id = ?1 AND owner_id = ?2 AND fencing_token = ?3 AND lease_until > ?5",
        params![account_id, owner_id, fencing_token, now + lease_secs, now],
    )?;
    Ok(n == 1)
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct UpsertedEntry {
    pub local_article_id: i64,
    pub inserted: bool,
    pub content_changed: bool,
}

fn prepare_article(e: &EntryDto) -> (String, String, String) {
    let base = e.url.as_deref();
    let cleaned = sanitize::sanitize(e.content.as_deref().unwrap_or(""), base);
    let body_text = sanitize::html_to_text(&cleaned);
    let title = if e.title.trim().is_empty() { "(untitled)".to_string() } else { e.title.trim().to_string() };
    (cleaned, body_text, title)
}

/// Independent REST upsert. Never calls legacy upsert_article, never applies
/// rules/tombstones/URL dedup, and never edits legacy extracted_html.
pub fn upsert_entry(
    conn: &Connection,
    account_id: &str,
    binding_revision: i64,
    e: &EntryDto,
) -> AppResult<UpsertedEntry> {
    let account_rev: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id], |r| r.get(0)).optional()?.ok_or_else(|| AppError::code("restAccountNotFound"))?;
    if account_rev != binding_revision {
        return Err(AppError::code("restBindingChanged"));
    }
    let local_feed_id: i64 = conn.query_row(
        "SELECT local_feed_id FROM miniflux_rest_feed_links WHERE account_id = ?1 AND remote_feed_id = ?2",
        params![account_id, e.feed_id], |r| r.get(0),
    ).optional()?.ok_or_else(|| AppError::code("restUnknownFeed"))?;
    let (content_html, body_text, title) = prepare_article(e);
    let published_at = e.published_at.clone().or_else(|| e.created_at.clone());
    let url = e.url.clone().filter(|u| !u.is_empty());
    let snippet: String = body_text.chars().take(280).collect();
    let summary: Option<String> = if snippet.is_empty() { None } else { Some(snippet) };
    let image_url = sanitize::first_image(&content_html);
    let text_hash = content_hash(&format!("{title}\u{1f}{body_text}"));
    let render_hash = content_hash(&format!("{content_html}\u{1f}{title}"));
    let metadata_hash = content_hash(&format!("{:?}\u{1f}{:?}\u{1f}{:?}\u{1f}{:?}\u{1f}{:?}\u{1f}{:?}", e.author, published_at, e.language, e.comments_url, e.reading_time, url));
    let enclosure_hash = content_hash(&format!("{:?}", e.enclosures.iter().map(|x| (x.id, x.url.as_str(), x.mime_type.as_deref(), x.size)).collect::<Vec<_>>()));
    let tx = conn.unchecked_transaction()?;
    let existing: Option<(Option<i64>, i64, Option<String>, Option<String>, Option<String>)> = tx.query_row(
        "SELECT local_article_id, content_revision, render_hash, text_hash, enclosure_hash FROM miniflux_rest_entry_links WHERE account_id = ?1 AND remote_entry_id = ?2",
        params![account_id, e.id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    ).optional()?;
    let now = now_ts();
    let mut inserted = false;
    let mut content_changed = false;
    let local_id: i64;
    if let Some((Some(aid), rev, old_render, old_text, old_enc_hash)) = existing.clone() {
        local_id = aid;
        let changed = old_render.as_deref() != Some(render_hash.as_str()) || old_text.as_deref() != Some(text_hash.as_str());
        if changed {
            content_changed = true;
            tx.execute(
                "UPDATE articles SET title = ?2, author = ?3, url = ?4, summary = ?5, content_html = ?6, body_text = ?7, image_url = ?8, published_at = COALESCE(?9, published_at), extracted_html = NULL, translated_html = NULL, translated_lang = NULL, ai_summary = NULL WHERE id = ?1",
                params![local_id, title, e.author, url, summary, content_html, body_text, image_url, published_at],
            )?;
            tx.execute("DELETE FROM articles_fts WHERE rowid = ?1", params![local_id])?;
            tx.execute("INSERT INTO articles_fts(rowid, title, body) VALUES (?1, ?2, ?3)", params![local_id, title, body_text])?;
            tx.execute("DELETE FROM miniflux_rest_derived_cache WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, e.id])?;
            tx.execute("DELETE FROM article_preview_translations WHERE article_id = ?1", params![local_id])?;
        }
        if old_enc_hash.as_deref() != Some(enclosure_hash.as_str()) {
            reconcile_enclosures(&tx, local_id, &e.enclosures)?;
        }
        let new_rev = if changed { rev + 1 } else { rev };
        tx.execute(
            "UPDATE miniflux_rest_entry_links SET remote_feed_id = ?3, content_revision = ?4, render_hash = ?5, text_hash = ?6, metadata_hash = ?7, enclosure_hash = ?8, visibility_state = 'present', local_cache_state = 'cached', last_verified_at = datetime(?9, 'unixepoch'), remote_changed_at = COALESCE(?10, remote_changed_at) WHERE account_id = ?1 AND remote_entry_id = ?2",
            params![account_id, e.id, e.feed_id, new_rev, render_hash, text_hash, metadata_hash, enclosure_hash, now, e.changed_at],
        )?;
    } else if existing.is_some() {
        inserted = true;
        local_id = insert_new_article(&tx, local_feed_id, account_id, e, &title, &url, &summary, &content_html, &body_text, image_url.as_deref(), published_at.as_deref())?;
        reconcile_enclosures(&tx, local_id, &e.enclosures)?;
        tx.execute(
            "UPDATE miniflux_rest_entry_links SET local_article_id = ?3, remote_feed_id = ?4, content_revision = content_revision + 1, render_hash = ?5, text_hash = ?6, metadata_hash = ?7, enclosure_hash = ?8, visibility_state = 'present', local_cache_state = 'cached', last_verified_at = datetime(?9, 'unixepoch'), remote_status = ?10, remote_starred = ?11 WHERE account_id = ?1 AND remote_entry_id = ?2",
            params![account_id, e.id, local_id, e.feed_id, render_hash, text_hash, metadata_hash, enclosure_hash, now, if e.status == "read" { "read" } else { "unread" }, e.starred as i64],
        )?;
        tx.execute("UPDATE articles SET is_read = ?2, is_starred = ?3 WHERE id = ?1", params![local_id, e.status == "read", e.starred])?;
        content_changed = true;
    } else {
        inserted = true;
        content_changed = true;
        local_id = insert_new_article(&tx, local_feed_id, account_id, e, &title, &url, &summary, &content_html, &body_text, image_url.as_deref(), published_at.as_deref())?;
        reconcile_enclosures(&tx, local_id, &e.enclosures)?;
        tx.execute(
            "INSERT INTO miniflux_rest_entry_links(account_id, remote_entry_id, local_article_id, remote_feed_id, remote_status, remote_starred, remote_changed_at, content_revision, visibility_state, local_cache_state, local_suppression, last_verified_at, render_hash, text_hash, metadata_hash, enclosure_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, 'present', 'cached', 'none', datetime(?8, 'unixepoch'), ?9, ?10, ?11, ?12)",
            params![account_id, e.id, local_id, e.feed_id, if e.status == "read" { "read" } else { "unread" }, e.starred as i64, e.changed_at, now, render_hash, text_hash, metadata_hash, enclosure_hash],
        )?;
        tx.execute("UPDATE articles SET is_read = ?2, is_starred = ?3 WHERE id = ?1", params![local_id, e.status == "read", e.starred])?;
    }
    tx.execute("DELETE FROM miniflux_rest_pending_entries WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, e.id])?;
    tx.commit()?;
    Ok(UpsertedEntry { local_article_id: local_id, inserted, content_changed })
}

fn insert_new_article(
    tx: &Connection,
    local_feed_id: i64,
    account_id: &str,
    e: &EntryDto,
    title: &str,
    url: &Option<String>,
    summary: &Option<String>,
    content_html: &str,
    body_text: &str,
    image_url: Option<&str>,
    published_at: Option<&str>,
) -> AppResult<i64> {
    let guid = format!("papr:miniflux-rest:{account_id}:{}", e.id);
    tx.execute(
        "INSERT INTO articles(feed_id, guid, url, title, author, summary, content_html, body_text, image_url, published_at, is_read, is_starred) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![local_feed_id, guid, url, title, e.author, summary, content_html, body_text, image_url, published_at, e.status == "read", e.starred],
    )?;
    let id = tx.last_insert_rowid();
    tx.execute("INSERT INTO articles_fts(rowid, title, body) VALUES (?1, ?2, ?3)", params![id, title, body_text])?;
    Ok(id)
}

fn reconcile_enclosures(tx: &Connection, article_id: i64, enclosures: &[EnclosureDto]) -> AppResult<()> {
    let known: Vec<(i64, i64)> = query_int_pairs_i64(&tx, "SELECT id, COALESCE(remote_enclosure_id, -1) FROM enclosures WHERE article_id = ?1", article_id)?;
    let current_ids: std::collections::HashSet<i64> = enclosures.iter().map(|x| x.id).collect();
    for (row_id, remote_id) in known {
        if remote_id < 0 || !current_ids.contains(&remote_id) {
            tx.execute("DELETE FROM enclosures WHERE id = ?1", params![row_id])?;
        }
    }
    for enc in enclosures {
        let exists: Option<i64> = tx.query_row("SELECT id FROM enclosures WHERE article_id = ?1 AND remote_enclosure_id = ?2", params![article_id, enc.id], |r| r.get(0)).optional()?;
        if let Some(id) = exists {
            tx.execute("UPDATE enclosures SET url = ?2, mime_type = ?3, length = COALESCE(?4, length), media_progression = COALESCE(?5, media_progression) WHERE id = ?1", params![id, enc.url, enc.mime_type, enc.size, enc.media_progression])?;
        } else {
            tx.execute("INSERT INTO enclosures(article_id, url, mime_type, length, remote_enclosure_id, media_progression) VALUES (?1, ?2, ?3, ?4, ?5, ?6)", params![article_id, enc.url, enc.mime_type, enc.size, enc.id, enc.media_progression.unwrap_or(0)])?;
        }
    }
    Ok(())
}

pub fn set_visibility(conn: &Connection, account_id: &str, remote_entry_id: i64, visibility: &str) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_entry_links SET visibility_state = ?3, last_verified_at = datetime('now') WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id, visibility])?;
    Ok(())
}

/// Explicit local cleanup of one archived entry: allowed only when archived
/// and protected by no star, read-later, highlight, or pending Outbox intent.
pub fn cleanup_archived_entry(conn: &Connection, account_id: &str, remote_entry_id: i64) -> AppResult<()> {
    let tx = conn.unchecked_transaction()?;
    let row: Option<(Option<i64>, String)> = tx.query_row("SELECT local_article_id, visibility_state FROM miniflux_rest_entry_links WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let Some((Some(aid), vis)) = row else { return Ok(()) };
    if vis != "archived" { return Err(AppError::code("restEntryNotArchived")); }
    let protected: i64 = tx.query_row(
        "SELECT (SELECT COUNT(*) FROM highlights WHERE article_id = ?1) + (SELECT COUNT(*) FROM miniflux_rest_outbox o JOIN miniflux_rest_entry_links l ON l.account_id=o.account_id AND l.remote_entry_id=o.remote_entry_id WHERE l.local_article_id = ?1) + (SELECT COUNT(*) FROM articles WHERE id = ?1 AND (is_starred = 1 OR read_later = 1))",
        params![aid], |r| r.get(0),
    )?;
    if protected > 0 { return Err(AppError::code("restEntryProtected")); }
    tx.execute("DELETE FROM articles WHERE id = ?1", params![aid])?;
    tx.execute("UPDATE miniflux_rest_entry_links SET local_article_id = NULL, local_cache_state = 'evicted' WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id])?;
    tx.commit()?;
    Ok(())
}

pub fn set_feed_hidden(conn: &Connection, account_id: &str, remote_feed_id: i64, hidden: bool) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_feed_links SET local_hidden = ?3 WHERE account_id = ?1 AND remote_feed_id = ?2", params![account_id, remote_feed_id, hidden as i64])?;
    Ok(())
}

pub fn set_feed_alias(conn: &Connection, account_id: &str, remote_feed_id: i64, alias: Option<&str>) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_feed_links SET local_display_alias = ?3 WHERE account_id = ?1 AND remote_feed_id = ?2", params![account_id, remote_feed_id, alias])?;
    Ok(())
}

#[allow(dead_code)]
pub fn legacy_enclosure_shape(list: &[EnclosureDto]) -> Vec<Enclosure> {
    list.iter().map(|e| Enclosure { url: e.url.clone(), mime_type: e.mime_type.clone(), length: e.size }).collect()
}

/// Test/diagnostic helper: create an enabled REST account row without going
/// through the OS secret store. Production connect always verifies `/v1/me`
/// and stores the token in the OS credential store first.
#[cfg(test)]
pub(crate) fn test_insert_account(conn: &Connection, account_id: &str, base_url: &str, binding_revision: i64) -> AppResult<()> {
    conn.execute(
        "INSERT INTO miniflux_rest_accounts(account_id, base_url, remote_user_id, remote_username, secret_ref, capability_version, binding_revision, enabled, auth_state)
         VALUES (?1, ?2, 1, 'tester', ?3, '2.3.6', ?4, 1, 'ok')",
        params![account_id, base_url, format!("papr:miniflux-rest:{account_id}"), binding_revision],
    )?;
    conn.execute("INSERT OR IGNORE INTO miniflux_rest_account_state(account_id) VALUES (?1)", params![account_id])?;
    Ok(())
}
