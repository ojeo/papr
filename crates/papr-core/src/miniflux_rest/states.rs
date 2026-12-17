//! Unified article state operations and the persistent REST Outbox state
//! machine. Local RSS, legacy GReader, and REST are routed by persisted
//! ownership (never by whichever account happens to be connected).
//!
//! Intent states: pending -> sending -> acknowledged -> verified (removed)
//!                                  sending -> diverged (no auto overwrite)
//!                                  sending -> paused (definite rejection)
//!                                  sending -> paused_uncertain (deadline/budget)
//!                                  paused_uncertain -> pending after a post-ACK read-back
//! Attempt outcomes: claimed -> applied | rejected | unknown | not_applied | abandoned
//! Only an UNKNOWN attempt outcome is automatically retried, and only with the
//! same desired value, up to UNKNOWN_RETRY_LIMIT attempts; then the intent is
//! paused_uncertain for an explicit user decision. A different new revision is
//! blocked by the same-field write gate while any attempt is claimed or unknown.

use super::{accounts, ApiErrorKind, RestApi};
use crate::db;
use crate::error::{AppError, AppResult};
use crate::models::ArticleQuery;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// Design §8.3.1: unknown write outcomes get a finite same-value retry
/// budget, then pause as a visible conflict instead of retrying forever.
const UNKNOWN_RETRY_LIMIT: i64 = 3;

pub fn now_ts() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// Which protocol owns a persisted article's read/starred state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateRoute {
    Local { article_id: i64 },
    Rest { article_id: i64, account_id: String, remote_entry_id: i64 },
}

pub fn route_for_article(conn: &Connection, article_id: i64) -> AppResult<StateRoute> {
    let feed_id: i64 = conn
        .query_row("SELECT feed_id FROM articles WHERE id = ?1", params![article_id], |r| r.get(0))
        .optional()?
        .ok_or_else(|| AppError::code("article-not-found"))?;
    if db::is_rest_feed(conn, feed_id)? {
        let (account_id, remote_entry_id): (String, i64) = conn.query_row(
            "SELECT account_id, remote_entry_id FROM miniflux_rest_entry_links WHERE local_article_id = ?1",
            params![article_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(StateRoute::Rest { article_id, account_id, remote_entry_id })
    } else {
        Ok(StateRoute::Local { article_id })
    }
}

/// Apply an explicit read or starred change through the unified service.
/// Local RSS: DB only (plus legacy GReader queue when that connection is
/// configured). REST: local projection + persistent per-article Outbox intent
/// in one transaction. Works offline/disconnected for REST articles.
pub fn set_field(conn: &Connection, article_id: i64, field: &str, value: bool) -> AppResult<StateRoute> {
    if !matches!(field, "read" | "starred") {
        return Err(AppError::code("restInvalidField"));
    }
    match route_for_article(conn, article_id)? {
        StateRoute::Local { article_id } => {
            let tx = conn.unchecked_transaction()?;
            if field == "read" {
                tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![article_id, value])?;
            } else {
                tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![article_id, value])?;
            }
            if db::is_freshrss_connected(&tx) {
                tx.execute(
                    "INSERT INTO sync_queue(article_id, field, value) VALUES (?1, ?2, ?3)
                     ON CONFLICT(article_id, field) DO UPDATE SET value = excluded.value",
                    params![article_id, field, value],
                )?;
            }
            tx.commit()?;
            Ok(StateRoute::Local { article_id })
        }
        StateRoute::Rest { article_id, account_id, remote_entry_id } => {
            let tx = conn.unchecked_transaction()?;
            let rev: i64 = tx.query_row(
                "SELECT CASE WHEN ?3 = 'read' THEN read_revision ELSE starred_revision END
                   FROM miniflux_rest_entry_links WHERE account_id = ?1 AND remote_entry_id = ?2",
                params![account_id, remote_entry_id, field],
                |r| r.get(0),
            )?;
            let rev = rev + 1;
            let binding_revision: i64 = tx.query_row(
                "SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1",
                params![account_id],
                |r| r.get(0),
            )?;
            if field == "read" {
                tx.execute("UPDATE miniflux_rest_entry_links SET read_revision = ?3 WHERE account_id = ?1 AND remote_entry_id = ?2 AND local_article_id = ?4", params![account_id, remote_entry_id, rev, article_id])?;
                tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![article_id, value])?;
            } else {
                tx.execute("UPDATE miniflux_rest_entry_links SET starred_revision = ?3 WHERE account_id = ?1 AND remote_entry_id = ?2 AND local_article_id = ?4", params![account_id, remote_entry_id, rev, article_id])?;
                tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![article_id, value])?;
            }
            let now = now_ts();
            // Determine whether this new value can be queued directly or is
            // blocked by an in-flight/unknown older attempt of the same field.
            let active = active_attempts_for_field(&tx, &account_id, remote_entry_id, field)?;
            let existing = get_intent(&tx, &account_id, remote_entry_id, field)?;
            let ack_unverified = existing.as_ref().is_some_and(|i| i.delivery_state == "acknowledged");
            let blocked = active.iter().any(|a| a.outcome == "claimed" || (a.outcome == "unknown" && a.sent_value != value)) || ack_unverified;
            let initial_state = if blocked { "paused_uncertain" } else { "pending" };
            tx.execute(
                "INSERT INTO miniflux_rest_outbox
                    (account_id, remote_entry_id, field, desired_value, revision, attempt_count, next_retry_at, binding_revision, created_at, updated_at, delivery_state)
                 VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7, ?6, ?6, ?8)
                 ON CONFLICT(account_id, remote_entry_id, field) DO UPDATE SET
                    desired_value = excluded.desired_value,
                    revision = excluded.revision,
                    binding_revision = excluded.binding_revision,
                    updated_at = excluded.updated_at,
                    delivery_state = excluded.delivery_state,
                    next_retry_at = excluded.next_retry_at,
                    last_error = NULL",
                params![account_id, remote_entry_id, field, value, rev, now, binding_revision, initial_state],
            )?;
            tx.commit()?;
            Ok(StateRoute::Rest { article_id, account_id, remote_entry_id })
        }
    }
}

pub fn set_read(conn: &Connection, article_id: i64, read: bool) -> AppResult<StateRoute> {
    set_field(conn, article_id, "read", read)
}
pub fn set_starred(conn: &Connection, article_id: i64, starred: bool) -> AppResult<StateRoute> {
    set_field(conn, article_id, "starred", starred)
}

/// Mark a concrete set of article ids as read and return the ids that actually
/// changed, routing each row by its persisted ownership. Local rows are flipped
/// together with their legacy sync-queue entries in one transaction; each REST
/// row goes through [`set_field`] so it gets its own per-article outbox intent
/// (never a remote account-level sweep). Ids that are already read or no longer
/// exist are ignored, which makes replaying a captured snapshot harmless.
pub fn mark_ids_read_changed(conn: &Connection, ids: &[i64]) -> AppResult<Vec<i64>> {
    let mut unique = ids.to_vec();
    unique.sort_unstable();
    unique.dedup();

    let mut rest_ids = Vec::new();
    let mut changed = Vec::new();
    let tx = conn.unchecked_transaction()?;
    for aid in unique {
        let feed_id: Option<i64> = tx
            .query_row(
                "SELECT feed_id FROM articles WHERE id = ?1 AND is_read = 0",
                params![aid],
                |r| r.get(0),
            )
            .optional()?;
        let Some(feed_id) = feed_id else { continue };
        if db::is_rest_feed(&tx, feed_id)? {
            rest_ids.push(aid);
            continue;
        }
        if db::is_freshrss_connected(&tx) {
            tx.execute(
                "INSERT INTO sync_queue(article_id, field, value) VALUES (?1, 'read', 1)
                 ON CONFLICT(article_id, field) DO UPDATE SET value = 1",
                params![aid],
            )?;
        }
        let n = tx.execute(
            "UPDATE articles SET is_read = 1 WHERE id = ?1 AND is_read = 0",
            params![aid],
        )?;
        if n > 0 {
            changed.push(aid);
        }
    }
    tx.commit()?;

    for aid in rest_ids {
        if set_field(conn, aid, "read", true).is_ok() {
            changed.push(aid);
        }
    }
    Ok(changed)
}

/// Count-only convenience wrapper for callers that do not need to patch UI
/// caches. Tauri commands use [`mark_ids_read_changed`] so the article list can
/// update rows in place instead of refetching and yanking them out of view.
pub fn mark_ids_read(conn: &Connection, ids: &[i64]) -> AppResult<usize> {
    Ok(mark_ids_read_changed(conn, ids)?.len())
}

/// Bulk mark-all for a view. Resolve the actual selected IDs first and group
/// by persisted ownership. REST rows each get a per-article intent through the
/// unified service (never a remote account-level mark-all, so articles not yet
/// downloaded are never affected).
pub fn mark_all_read_changed(conn: &Connection, query: &ArticleQuery) -> AppResult<Vec<i64>> {
    let (pred, id): (&str, Option<i64>) = match query {
        ArticleQuery::All | ArticleQuery::Unread => ("1=1", None),
        ArticleQuery::Starred => ("is_starred = 1", None),
        ArticleQuery::ReadLater => ("read_later = 1", None),
        ArticleQuery::Feed(id) => ("feed_id = ?1", Some(*id)),
        ArticleQuery::Folder(id) => ("feed_id IN (SELECT id FROM feeds WHERE folder_id = ?1)", Some(*id)),
        ArticleQuery::Tag(id) => ("id IN (SELECT article_id FROM article_tags WHERE tag_id = ?1)", Some(*id)),
    };
    let bind: Vec<i64> = id.into_iter().collect();
    let sql = format!("SELECT id FROM articles WHERE ({pred}) AND is_read = 0");
    let mut stmt = conn.prepare(&sql)?;
    let ids: Vec<i64> = if bind.is_empty() {
        stmt.query_map([], |r| r.get(0))?.collect::<Result<Vec<_>, _>>()?
    } else {
        stmt.query_map(params_from_iter(bind.clone()), |r| r.get(0))?.collect::<Result<Vec<_>, _>>()?
    };
    drop(stmt);
    mark_ids_read_changed(conn, &ids)
}

/// Count-only wrapper for the view-wide bulk mark-read service.
pub fn mark_all_read(conn: &Connection, query: &ArticleQuery) -> AppResult<usize> {
    Ok(mark_all_read_changed(conn, query)?.len())
}

// ───────────────────────── Outbox persistence & state machine ─────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutboxIntent {
    pub account_id: String,
    pub remote_entry_id: i64,
    pub field: String,
    pub desired_value: bool,
    pub revision: i64,
    pub attempt_count: i64,
    pub next_retry_at: Option<i64>,
    pub binding_revision: i64,
    pub delivery_state: String,
    pub ack_revision: Option<i64>,
    pub ack_value: Option<bool>,
    pub ack_at: Option<i64>,
    pub verify_due_at: Option<i64>,
    pub conflict_count: i64,
    pub last_error: Option<String>,
}

fn row_to_intent(r: &rusqlite::Row) -> rusqlite::Result<OutboxIntent> {
    Ok(OutboxIntent {
        account_id: r.get(0)?, remote_entry_id: r.get(1)?, field: r.get(2)?,
        desired_value: r.get::<_, i64>(3)? != 0, revision: r.get(4)?, attempt_count: r.get(5)?,
        next_retry_at: r.get(6)?, binding_revision: r.get(7)?, delivery_state: r.get(8)?,
        ack_revision: r.get(9)?, ack_value: r.get::<_, Option<i64>>(10)?.map(|v| v != 0),
        ack_at: r.get(11)?, verify_due_at: r.get(12)?, conflict_count: r.get(13)?, last_error: r.get(14)?,
    })
}

const INTENT_COLS: &str = "account_id, remote_entry_id, field, desired_value, revision, attempt_count, next_retry_at, binding_revision, delivery_state, ack_revision, ack_value, ack_at, verify_due_at, conflict_count, last_error";

pub fn list_intents(conn: &Connection, account_id: &str) -> AppResult<Vec<OutboxIntent>> {
    let mut stmt = conn.prepare(&format!("SELECT {INTENT_COLS} FROM miniflux_rest_outbox WHERE account_id = ?1 ORDER BY remote_entry_id, field"))?;
    let rows = stmt.query_map(params![account_id], row_to_intent)?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_intent(conn: &Connection, account_id: &str, remote_entry_id: i64, field: &str) -> AppResult<Option<OutboxIntent>> {
    Ok(conn.query_row(&format!("SELECT {INTENT_COLS} FROM miniflux_rest_outbox WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3"), params![account_id, remote_entry_id, field], row_to_intent).optional()?)
}

#[derive(Debug, Clone)]
pub struct ActiveAttempt {
    pub attempt_id: i64,
    pub request_id: String,
    pub sent_revision: i64,
    pub sent_value: bool,
    pub outcome: String,
    pub request_deadline: i64,
    pub request_seq: i64,
}

pub fn active_attempts_for_field(conn: &Connection, account_id: &str, remote_entry_id: i64, field: &str) -> AppResult<Vec<ActiveAttempt>> {
    let mut stmt = conn.prepare(
        "SELECT attempt_id, request_id, sent_revision, sent_value, outcome, request_deadline, request_seq
           FROM miniflux_rest_delivery_attempts
          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3
            AND outcome IN ('claimed', 'unknown')",
    )?;
    let rows = stmt.query_map(params![account_id, remote_entry_id, field], |r| {
        Ok(ActiveAttempt {
            attempt_id: r.get(0)?, request_id: r.get(1)?, sent_revision: r.get(2)?,
            sent_value: r.get::<_, i64>(3)? != 0, outcome: r.get(4)?, request_deadline: r.get(5)?, request_seq: r.get(6)?,
        })
    })?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn allocate_request_seq(conn: &Connection) -> AppResult<i64> {
    Ok(conn.query_row(
        "INSERT INTO miniflux_rest_sequences(name, value) VALUES ('rest_request_seq', 1)
         ON CONFLICT(name) DO UPDATE SET value = value + 1 RETURNING value",
        [],
        |r| r.get(0),
    )?)
}

/// Atomically claim a pending intent if it is due, no same-field attempt is
/// still claimed/unknown, and binding revision matches. Allocates request_seq.
pub fn claim_intent(
    conn: &Connection,
    account_id: &str,
    remote_entry_id: i64,
    field: &str,
    fencing_token: i64,
    now: i64,
    request_timeout_secs: i64,
) -> AppResult<Option<(i64, String, i64, OutboxIntent)>> {
    let tx = conn.unchecked_transaction()?;
    // Fencing at the actual claim transaction: an expired/stale worker cannot
    // allocate a new request sequence or mark an intent as sending.
    if !super::repository::lease_is_current(&tx, account_id, fencing_token, now)? {
        return Err(AppError::code("restLeaseLost"));
    }
    let Some(intent) = get_intent(&tx, account_id, remote_entry_id, field)? else { return Ok(None) };
    if intent.delivery_state != "pending" { return Ok(None); }
    if let Some(due) = intent.next_retry_at { if due > now { return Ok(None); } }
    let active = active_attempts_for_field(&tx, account_id, remote_entry_id, field)?;
    // Same-field write gate: an in-flight request, or an UNKNOWN request whose
    // sent value differs from the current desired value, forbids sending the
    // new revision. An UNKNOWN attempt with the SAME value may be retried
    // idempotently with the same absolute value.
    if active.iter().any(|a| a.outcome == "claimed" || (a.outcome == "unknown" && a.sent_value != intent.desired_value)) {
        return Ok(None);
    }
    let _ = active;
    let account_binding: i64 = tx.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id], |r| r.get(0))?;
    if intent.binding_revision != account_binding { return Ok(None); }
    let seq: i64 = tx.query_row(
        "INSERT INTO miniflux_rest_sequences(name, value) VALUES ('rest_request_seq', 1)
         ON CONFLICT(name) DO UPDATE SET value = value + 1 RETURNING value",
        [], |r| r.get(0),
    )?;
    let request_id = accounts::new_uuid();
    let deadline = now + request_timeout_secs.max(5);
    tx.execute(
        "INSERT INTO miniflux_rest_delivery_attempts
            (request_id, account_id, remote_entry_id, field, sent_revision, sent_value, binding_revision, fencing_token, request_seq, sent_at, request_deadline, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'claimed')",
        params![request_id, account_id, remote_entry_id, field, intent.revision, intent.desired_value, intent.binding_revision, fencing_token, seq, now, deadline],
    )?;
    let attempt_id = tx.last_insert_rowid();
    tx.execute(
        "UPDATE miniflux_rest_outbox SET delivery_state = 'sending', attempt_count = attempt_count + 1, updated_at = ?4,
                ack_revision = NULL, ack_value = NULL, ack_at = NULL, verify_due_at = NULL
          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?5",
        params![account_id, remote_entry_id, field, now, intent.revision],
    )?;
    tx.commit()?;
    let mut intent = intent;
    intent.attempt_count += 1;
    Ok(Some((attempt_id, request_id, seq, intent)))
}

/// Record the HTTP result of a claimed attempt:
/// applied -> intent acknowledged (tentative, awaiting post-ACK read-back);
/// unknown -> attempt unknown, intent remains pending for SAME-VALUE retry;
/// any definite rejection -> intent paused, never silently retried.
/// A newer revision already present is preserved; old attempt cannot delete it.
pub fn complete_attempt(
    conn: &Connection,
    account_id: &str,
    attempt_id: i64,
    outcome: &str,
    error: Option<&str>,
    now: i64,
    retry_delay_secs: i64,
) -> AppResult<()> {
    let tx = conn.unchecked_transaction()?;
    let attempt: Option<(i64, String, String, i64, bool, i64)> = tx.query_row(
        "SELECT remote_entry_id, field, account_id, sent_revision, sent_value, fencing_token FROM miniflux_rest_delivery_attempts WHERE attempt_id = ?1",
        params![attempt_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get::<_, i64>(4)? != 0, r.get(5)?)),
    ).optional()?;
    let Some((remote_entry_id, field, acct, sent_revision, sent_value, attempt_token)) = attempt else { return Ok(()) };
    if acct != account_id { return Err(AppError::code("restAttemptAccountMismatch")); }
    // The token is bound to the original claim. If it is no longer the active
    // fencing token, do not record a result against outbox/invalidation state.
    if !super::repository::lease_is_current(&tx, account_id, attempt_token, now)? {
        return Err(AppError::code("restLeaseLost"));
    }
    let cleaned_error = error.map(super::redact_secrets);
    tx.execute(
        "UPDATE miniflux_rest_delivery_attempts SET outcome = ?2, response_at = ?3,
                became_unknown_at = CASE WHEN ?2 = 'unknown' THEN ?3 ELSE became_unknown_at END
          WHERE attempt_id = ?1",
        params![attempt_id, outcome, now],
    )?;
    if let Some(intent) = get_intent(&tx, account_id, remote_entry_id, &field)? {
        // An applied attempt always gets a post-ACK causal barrier sequence
        // and is recorded as ACK evidence, even when a newer local revision
        // already superseded it. In the superseded case the intent stays
        // `paused_uncertain` (the newer desired value must not be
        // overwritten), and a read-back that starts after this ACK can
        // release the new revision without any user action.
        if outcome == "applied" {
            let seq: i64 = tx.query_row(
                "INSERT INTO miniflux_rest_sequences(name, value) VALUES ('rest_request_seq', 1)
                 ON CONFLICT(name) DO UPDATE SET value = value + 1 RETURNING value", [], |r| r.get(0),
            )?;
            if field == "read" {
                tx.execute("UPDATE miniflux_rest_entry_links SET read_ack_seq = ?3 WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id, seq])?;
            } else {
                tx.execute("UPDATE miniflux_rest_entry_links SET starred_ack_seq = ?3 WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id, seq])?;
            }
        }
        if intent.revision == sent_revision {
            match outcome {
                "applied" => {
                    tx.execute(
                        "UPDATE miniflux_rest_outbox SET delivery_state = 'acknowledged', ack_revision = ?4, ack_value = ?5, ack_at = ?3, verify_due_at = ?3, last_error = NULL, updated_at = ?3
                          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?6 AND revision = ?4",
                        params![account_id, remote_entry_id, now, sent_revision, sent_value as i64, field],
                    )?;
                }
                "unknown" => {
                    let unknown_count: i64 = tx.query_row(
                        "SELECT COUNT(*) FROM miniflux_rest_delivery_attempts WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND sent_revision = ?4 AND outcome = 'unknown'",
                        params![account_id, remote_entry_id, field, sent_revision], |r| r.get(0),
                    )?;
                    if unknown_count >= UNKNOWN_RETRY_LIMIT {
                        tx.execute(
                            "UPDATE miniflux_rest_outbox SET delivery_state = 'paused_uncertain', next_retry_at = NULL, last_error = ?4, conflict_count = conflict_count + 1, updated_at = ?3
                              WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?5 AND revision = ?6",
                            params![account_id, remote_entry_id, now, cleaned_error, field, sent_revision],
                        )?;
                    } else {
                        let next = now + retry_delay_secs.max(1);
                        tx.execute(
                            "UPDATE miniflux_rest_outbox SET delivery_state = 'pending', next_retry_at = ?4, last_error = ?5, updated_at = ?3
                              WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?6 AND revision = ?7",
                            params![account_id, remote_entry_id, now, next, cleaned_error, field, sent_revision],
                        )?;
                    }
                }
                _ => {
                    tx.execute(
                        "UPDATE miniflux_rest_outbox SET delivery_state = 'paused', last_error = ?4, updated_at = ?3
                          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?5 AND revision = ?6",
                        params![account_id, remote_entry_id, now, cleaned_error, field, sent_revision],
                    )?;
                }
            }
        } else if outcome == "applied" {
            // Preserve the newer revision's delivery_state, but attach the
            // old attempt's ACK evidence so verify_acknowledged / read-back
            // can decide whether to send the latest value.
            tx.execute(
                "UPDATE miniflux_rest_outbox SET ack_revision = ?4, ack_value = ?5, ack_at = ?3, verify_due_at = ?3, last_error = NULL, updated_at = ?3
                  WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?6 AND revision = ?7",
                params![account_id, remote_entry_id, now, sent_revision, sent_value as i64, field, intent.revision],
            )?;
        } else {
            tx.execute(
                "UPDATE miniflux_rest_outbox SET last_error = COALESCE(?4, last_error), updated_at = ?3
                  WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?5",
                params![account_id, remote_entry_id, now, cleaned_error, field],
            )?;
        }
    }
    // If a newer local intent was waiting only because of this attempt or its
    // unverified ACK, reopen it when no gate remains. If the old attempt was
    // APPLIED, the newer value still waits until a post-ACK read-back has
    // verified or diverged (handled in apply_readback), never sent blindly.
    if let Some(cur) = get_intent(&tx, account_id, remote_entry_id, &field)? {
        if cur.revision != sent_revision && cur.delivery_state == "paused_uncertain" {
            let gate = active_attempts_for_field(&tx, account_id, remote_entry_id, &field)?
                .iter().any(|a| a.outcome == "claimed" || (a.outcome == "unknown" && a.sent_value != cur.desired_value));
            let old_ack_unverified: i64 = tx.query_row(
                "SELECT COUNT(*) FROM miniflux_rest_delivery_attempts WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND sent_revision = ?4 AND outcome = 'applied'",
                params![account_id, remote_entry_id, field, sent_revision], |r| r.get(0),
            )?;
            // An applied OLD attempt with a newer desired value is UNKNOWN
            // relative to the new desired value until a read-back confirms
            // what the server holds; keep it paused_uncertain. Only definite
            // failure/unapplied old attempts unlock the newer value.
            if !gate && old_ack_unverified == 0 {
                tx.execute(
                    "UPDATE miniflux_rest_outbox SET delivery_state = 'pending', next_retry_at = NULL, updated_at = ?4
                      WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?5",
                    params![account_id, remote_entry_id, field, now, cur.revision],
                )?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

/// Stale claimed attempts past their local hard deadline become unknown.
/// Never assumes the server aborted the request; blocks new different values.
pub fn expire_overdue_attempts(conn: &Connection, account_id: &str, now: i64) -> AppResult<usize> {
    let tx = conn.unchecked_transaction()?;
    let rows: Vec<(i64, i64, String, i64)> = {
        let mut stmt = tx.prepare("SELECT attempt_id, remote_entry_id, field, sent_revision FROM miniflux_rest_delivery_attempts WHERE account_id = ?1 AND outcome = 'claimed' AND request_deadline <= ?2")?;
        let v = stmt.query_map(params![account_id, now], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))? .collect::<Result<Vec<_>, _>>()?;
        v
    };
    let mut n = 0;
    for (attempt_id, remote_entry_id, field, sent_revision) in rows {
        tx.execute("UPDATE miniflux_rest_delivery_attempts SET outcome = 'unknown', became_unknown_at = ?2 WHERE attempt_id = ?1", params![attempt_id, now])?;
        if let Some(intent) = get_intent(&tx, account_id, remote_entry_id, &field)? {
            if intent.delivery_state == "sending" {
                let unknown_count: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM miniflux_rest_delivery_attempts WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND sent_revision = ?4 AND outcome = 'unknown'",
                    params![account_id, remote_entry_id, field, sent_revision], |r| r.get(0),
                )?;
                if unknown_count >= UNKNOWN_RETRY_LIMIT {
                    tx.execute(
                        "UPDATE miniflux_rest_outbox SET delivery_state = 'paused_uncertain', next_retry_at = NULL, last_error = 'write outcome unknown after deadline; retry budget reached', conflict_count = conflict_count + 1, updated_at = ?4
                          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?5",
                        params![account_id, remote_entry_id, field, now, intent.revision],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE miniflux_rest_outbox SET delivery_state = 'pending', next_retry_at = ?4, last_error = 'write outcome unknown after deadline', updated_at = ?5
                          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?6",
                        params![account_id, remote_entry_id, field, now, now + 5, intent.revision],
                    )?;
                }
            }
        }
        n += 1;
    }
    tx.commit()?;
    Ok(n)
}

fn set_remote_observation(tx: &Connection, account_id: &str, remote_entry_id: i64, field: &str, observed: bool, seq: i64, now: i64) -> AppResult<()> {
    if field == "read" {
        tx.execute(
            "UPDATE miniflux_rest_entry_links SET remote_status = ?3, read_observed_seq = ?4, observed_at = datetime(?5, 'unixepoch')
              WHERE account_id = ?1 AND remote_entry_id = ?2",
            params![account_id, remote_entry_id, if observed { "read" } else { "unread" }, seq, now],
        )?;
    } else {
        tx.execute(
            "UPDATE miniflux_rest_entry_links SET remote_starred = ?3, starred_observed_seq = ?4, observed_at = datetime(?5, 'unixepoch')
              WHERE account_id = ?1 AND remote_entry_id = ?2",
            params![account_id, remote_entry_id, observed as i64, seq, now],
        )?;
    }
    Ok(())
}

/// Process a read-back observation for one field. Sequence barrier: only
/// accept observations newer than last accepted observation and newer than any
/// local user operation / ACK that it is supposed to confirm.
/// - pending/sending/paused intent: local projection wins; remote
///   observation stored for conflict visibility, intent untouched.
/// - paused_uncertain intent with an older ACK (ack_revision < revision):
///   a read-back started after that ACK may release it - latest desired
///   already observed -> verified; old ack value observed -> pending
///   (send the latest revision); anything else -> diverged.
/// - acknowledged intent: matching value -> verified (remove intent);
///   mismatching value -> 'diverged'; NEVER auto-resend.
/// - no intent: remote observation wins and updates local projection.
pub fn apply_readback(
    conn: &Connection,
    account_id: &str,
    remote_entry_id: i64,
    field: &str,
    observed: bool,
    observed_seq: i64,
    now: i64,
) -> AppResult<()> {
    let tx = conn.unchecked_transaction()?;
    let row: Option<(Option<i64>, i64, i64, i64, i64)> = tx.query_row(
        "SELECT local_article_id, read_observed_seq, starred_observed_seq, read_ack_seq, starred_ack_seq FROM miniflux_rest_entry_links WHERE account_id = ?1 AND remote_entry_id = ?2",
        params![account_id, remote_entry_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    ).optional()?;
    let Some((local_article, read_seq, starred_seq, read_ack_seq, starred_ack_seq)) = row else { return Ok(()) };
    let last_seq = if field == "read" { read_seq } else { starred_seq };
    let ack_seq = if field == "read" { read_ack_seq } else { starred_ack_seq };
    if observed_seq <= last_seq { tx.commit()?; return Ok(()); }
    let intent = get_intent(&tx, account_id, remote_entry_id, field)?;
    if let Some(intent) = intent {
        match intent.delivery_state.as_str() {
            "paused_uncertain" => {
                set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
                // A newer revision may have superseded an older attempt that
                // was already ACKed. Its ACK evidence is stored on this
                // intent (ack_revision < revision). Only a read-back that
                // started after that ACK may release the gate:
                //   observed == latest desired  -> already verified, drop it
                //   observed == old ack value   -> old ACK confirmed; send latest
                //   anything else               -> real divergence, needs user
                let old_ack = intent.ack_revision.is_some_and(|r| r < intent.revision);
                if old_ack && observed_seq > ack_seq {
                    if observed == intent.desired_value {
                        if let Some(aid) = local_article {
                            if field == "read" { tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![aid, observed])?; }
                            else { tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![aid, observed])?; }
                        }
                        tx.execute("DELETE FROM miniflux_rest_outbox WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?4", params![account_id, remote_entry_id, field, intent.revision])?;
                    } else if intent.ack_value == Some(observed) {
                        // The old applied write is confirmed. The newer local
                        // revision is now known not to be on the server: let
                        // the next claim send it as an absolute value.
                        tx.execute(
                            "UPDATE miniflux_rest_outbox SET delivery_state = 'pending', next_retry_at = NULL, last_error = NULL, updated_at = ?4
                              WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?5",
                            params![account_id, remote_entry_id, field, now, intent.revision],
                        )?;
                    } else {
                        tx.execute(
                            "UPDATE miniflux_rest_outbox SET delivery_state = 'diverged', last_error = 'remote observation differs after ACK', updated_at = ?4
                              WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3",
                            params![account_id, remote_entry_id, field, now],
                        )?;
                    }
                }
            }
            "pending" | "sending" | "paused" => {
                set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
            }
            "acknowledged" => {
                // For an ACK to be verified, the read must have started after
                // the post-ACK causal barrier sequence.
                let read_after_ack = observed_seq > ack_seq && observed_seq > last_seq;
                if read_after_ack && intent.desired_value == observed {
                    set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
                    if let Some(aid) = local_article {
                        if field == "read" { tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![aid, observed])?; }
                        else { tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![aid, observed])?; }
                    }
                    tx.execute("DELETE FROM miniflux_rest_outbox WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND revision = ?4", params![account_id, remote_entry_id, field, intent.revision])?;
                } else if read_after_ack {
                    set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
                    tx.execute(
                        "UPDATE miniflux_rest_outbox SET delivery_state = 'diverged', last_error = 'remote observation differs after ACK', updated_at = ?4
                          WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3",
                        params![account_id, remote_entry_id, field, now],
                    )?;
                }
            }
            "diverged" => {
                // A prior divergence exists; a newer observation updates only
                // the remote record. Local projection and intent remain until
                // the user explicitly resolves the conflict.
                set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
            }
            _ => {}
        }
        tx.commit()?;
        return Ok(());
    }
    // No local intent: normal remote observation wins.
    set_remote_observation(&tx, account_id, remote_entry_id, field, observed, observed_seq, now)?;
    if let Some(aid) = local_article {
        if field == "read" { tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![aid, observed])?; }
        else { tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![aid, observed])?; }
    }
    tx.commit()?;
    Ok(())
}

/// Observe full entry state from a pull (bootstrap, incremental, single GET).
/// Applies read and starred fields independently using the same projection
/// rules as read-back. Returns number of fields physically changed.
pub fn observe_entry_state(
    conn: &Connection,
    account_id: &str,
    remote_entry_id: i64,
    read: bool,
    starred: bool,
    changed_at: Option<&str>,
    seq: i64,
    now: i64,
) -> AppResult<usize> {
    let tx = conn.unchecked_transaction()?;
    if let Some(c) = changed_at {
        tx.execute("UPDATE miniflux_rest_entry_links SET remote_changed_at = ?3 WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, remote_entry_id, c])?;
    }
    tx.commit()?;
    let before: Option<(bool, bool)> = conn.query_row(
        "SELECT is_read, is_starred FROM miniflux_rest_entry_links l JOIN articles a ON a.id = l.local_article_id WHERE l.account_id = ?1 AND l.remote_entry_id = ?2",
        params![account_id, remote_entry_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    apply_readback(conn, account_id, remote_entry_id, "read", read, seq, now)?;
    apply_readback(conn, account_id, remote_entry_id, "starred", starred, seq, now)?;
    let _ = before;
    Ok(0)
}

/// Preview of intents currently claimable (no side effects).
pub fn claimable_intents(conn: &Connection, account_id: &str, now: i64) -> AppResult<Vec<OutboxIntent>> {
    let all = list_intents(conn, account_id)?;
    let mut out = Vec::new();
    for i in all {
        if i.delivery_state != "pending" { continue; }
        if let Some(due) = i.next_retry_at { if due > now { continue; } }
        let active = active_attempts_for_field(conn, account_id, i.remote_entry_id, &i.field)?;
        let allowed = active.iter().all(|a| a.outcome == "unknown" && a.sent_value == i.desired_value);
        if allowed {
            out.push(i);
        }
    }
    Ok(out)
}

/// Explicit user decision for a diverged/uncertain/paused intent.
/// accept_remote: archive intent, adopt last trusted remote observation.
/// retry_local: user takes responsibility; any old claimed/unknown attempts are
/// abandoned and latest local value is queued for an absolute write.
pub fn resolve_conflict(conn: &Connection, account_id: &str, remote_entry_id: i64, field: &str, decision: &str) -> AppResult<()> {
    let tx = conn.unchecked_transaction()?;
    let Some(intent) = get_intent(&tx, account_id, remote_entry_id, field)? else { return Ok(()) };
    match decision {
        "accept_remote" => {
            let is_read = field == "read";
            let (local, remote): (Option<i64>, bool) = if is_read {
                let (l, rs): (Option<i64>, String) = tx.query_row("SELECT l.local_article_id, l.remote_status FROM miniflux_rest_entry_links l WHERE l.account_id = ?1 AND l.remote_entry_id = ?2", params![account_id, remote_entry_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
                (l, rs == "read")
            } else {
                let (l, rs): (Option<i64>, i64) = tx.query_row("SELECT l.local_article_id, l.remote_starred FROM miniflux_rest_entry_links l WHERE l.account_id = ?1 AND l.remote_entry_id = ?2", params![account_id, remote_entry_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
                (l, rs != 0)
            };
            if let Some(aid) = local {
                if is_read { tx.execute("UPDATE articles SET is_read = ?2 WHERE id = ?1", params![aid, remote])?; }
                else { tx.execute("UPDATE articles SET is_starred = ?2 WHERE id = ?1", params![aid, remote])?; }
            }
            tx.execute("DELETE FROM miniflux_rest_outbox WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3", params![account_id, remote_entry_id, field])?;
        }
        "retry_local" => {
            let _ = intent;
            tx.execute("UPDATE miniflux_rest_delivery_attempts SET outcome = 'abandoned' WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3 AND outcome IN ('claimed', 'unknown')", params![account_id, remote_entry_id, field])?;
            tx.execute("UPDATE miniflux_rest_outbox SET delivery_state = 'pending', next_retry_at = NULL, last_error = NULL, ack_revision = NULL, ack_value = NULL, ack_at = NULL, verify_due_at = NULL WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3", params![account_id, remote_entry_id, field])?;
        }
        _ => return Err(AppError::code("restInvalidDecision")),
    }
    tx.commit()?;
    Ok(())
}

/// Flush currently claimable REST intents over the network, one per-article,
/// per-field absolute PUT. Never called for disconnected/unverified accounts.
pub async fn flush_outbox(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    fencing_token: i64,
    request_timeout_secs: i64,
    lease: &mut super::sync::LeaseGuard<'_>,
) -> AppResult<usize> {
    let now = now_ts();
    expire_overdue_attempts(conn, account_id, now)?;
    let claimable = claimable_intents(conn, account_id, now)?;
    let mut sent = 0usize;
    for intent in claimable {
        // Commit-boundary fence: validate and renew before claiming each write.
        lease.ensure(conn)?;
        let Some((attempt_id, _request_id, _seq, intent)) = claim_intent(conn, account_id, intent.remote_entry_id, &intent.field, fencing_token, now, request_timeout_secs)? else { continue };
        sent += 1;
        let result = if intent.field == "read" {
            api.update_entries(&[intent.remote_entry_id], Some(if intent.desired_value { "read" } else { "unread" }), None).await
        } else {
            api.update_entries(&[intent.remote_entry_id], None, Some(intent.desired_value)).await
        };
        // If the lease was lost while the request was in flight, do not record
        // its outcome: the durable attempt remains claimed and expires as
        // unknown for the new owner, never a stale-worker commit.
        lease.ensure(conn)?;
        let finished = now_ts();
        match result {
            Ok(()) => complete_attempt(conn, account_id, attempt_id, "applied", None, finished, 0)?,
            Err(e) => {
                let outcome = if e.write_outcome_unknown() { "unknown" } else { "rejected" };
                let backoff = e.retry_after_secs.unwrap_or_else(|| ((1u64 << intent.attempt_count.min(5)).min(60)) as u64);
                complete_attempt(conn, account_id, attempt_id, outcome, Some(&e.detail), finished, backoff as i64)?;
            }
        }
    }
    Ok(sent)
}

/// Verify acknowledged intents via read-back that starts after their ACK.
/// Also verifies a superseded newer revision whose older attempt was ACKed:
/// its ACK evidence is stored on the intent (ack_revision < revision), and a
/// fresh read-back after that ACK can release it to pending.
/// Returns count still awaiting confirmation (network failed, etc.).
pub async fn verify_acknowledged(conn: &mut Connection, api: &RestApi, account_id: &str, lease: &mut super::sync::LeaseGuard<'_>) -> AppResult<usize> {
    let now = now_ts();
    let due: Vec<OutboxIntent> = {
        let all = list_intents(conn, account_id)?;
        all.into_iter().filter(|i| {
            i.verify_due_at.is_some_and(|d| d <= now)
                && (i.delivery_state == "acknowledged"
                    || (i.delivery_state == "paused_uncertain"
                        && i.ack_revision.is_some_and(|r| r < i.revision)))
        }).collect()
    };
    let mut remaining = 0usize;
    for intent in due {
        lease.ensure(conn)?;
        let seq = allocate_request_seq(conn)?;
        let fetched = api.entry(intent.remote_entry_id).await;
        lease.ensure(conn)?;
        match fetched {
            Ok(dto) => {
                let observed = if intent.field == "read" { dto.status == "read" } else { dto.starred };
                apply_readback(conn, account_id, intent.remote_entry_id, &intent.field, observed, seq, now_ts())?;
            }
            Err(e) if matches!(e.kind, ApiErrorKind::NotFound) => {
                conn.execute("UPDATE miniflux_rest_outbox SET delivery_state = 'paused', last_error = 'entry not accessible during verification' WHERE account_id = ?1 AND remote_entry_id = ?2 AND field = ?3", params![account_id, intent.remote_entry_id, intent.field])?;
            }
            Err(_) => { remaining += 1; }
        }
    }
    Ok(remaining)
}

pub fn has_inflight_or_unverified(conn: &Connection, account_id: &str) -> AppResult<bool> {
    let n: i64 = conn.query_row(
        "SELECT (SELECT COUNT(*) FROM miniflux_rest_outbox WHERE account_id = ?1 AND delivery_state IN ('sending','acknowledged')) + (SELECT COUNT(*) FROM miniflux_rest_delivery_attempts WHERE account_id = ?1 AND outcome IN ('claimed','unknown'))",
        params![account_id], |r| r.get(0),
    )?;
    Ok(n > 0)
}

pub fn outbox_state_counts(conn: &Connection, account_id: &str) -> AppResult<HashMap<String, i64>> {
    let mut stmt = conn.prepare("SELECT delivery_state, COUNT(*) FROM miniflux_rest_outbox WHERE account_id = ?1 GROUP BY delivery_state")?;
    let rows = stmt.query_map(params![account_id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<HashMap<String, i64>, _>>()?;
    Ok(rows)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::miniflux_rest::states;
    use crate::miniflux_rest::repository::{self, now_ts, test_insert_account};
    use crate::miniflux_rest::sync::test_process_entry;
    use crate::miniflux_rest::{CategoryDto, EnclosureDto, EntryDto, FeedDto, RestApi, TempFetchPolicy};
    use crate::miniflux_rest::temp_extract::{self, TempExtractionCache};
    use rusqlite::Connection;

    fn db() -> Connection {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        crate::db::test_migrate(&mut conn);
        conn
    }

    fn account(conn: &Connection) {
        test_insert_account(conn, "acc-1", "https://mf.example.org", 1).unwrap();
        // Outbox claim/complete now enforces the real fencing token in tests too.
        // Grant a fixture lease token 1; lease-specific tests reset this row.
        conn.execute("INSERT INTO miniflux_rest_task_leases(account_id, owner_id, lease_until, fencing_token) VALUES ('acc-1', 'test-fixture', ?1, 1)", params![now_ts() + 86400]).unwrap();
        repository::sync_structure(conn, "acc-1", 1, &[CategoryDto { id: 7, title: "News".into(), hide_globally: false }], &[
            FeedDto { id: 11, title: "Feed".into(), feed_url: "https://rss.example.org/feed.xml".into(), site_url: "https://site.example.org".into(), description: String::new(), language: "en".into(), category: Some(CategoryDto { id: 7, title: "News".into(), hide_globally: false }), checked_at: None, parsing_error_message: None, disabled: false },
        ]).unwrap();
    }

    fn entry(id: i64, content: &str, status: &str, starred: bool) -> EntryDto {
        EntryDto { id, feed_id: 11, title: format!("Entry {id}"), url: Some(format!("https://site.example.org/{id}")), author: Some("Author".into()), content: Some(content.into()), status: status.into(), starred, published_at: Some("2026-01-01T00:00:00Z".into()), created_at: None, changed_at: Some("2026-01-01T00:00:00Z".into()), comments_url: None, reading_time: Some(2), language: Some("en".into()), share_code: None, hash: None, enclosures: vec![EnclosureDto { id: 99, url: "https://cdn.example.org/a.mp3".into(), mime_type: Some("audio/mpeg".into()), size: Some(1234), media_progression: Some(0) }] }
    }

    #[test]
    fn independent_upsert_replaces_legacy_semantics_and_tracks_content() {
        let conn = db();
        account(&conn);
        let a = entry(101, "<p>Hello <b>world</b><script>alert(1)</script></p>", "unread", false);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &a).unwrap();
        assert!(u.inserted && u.content_changed);
        let detail = crate::db::get_article(&conn, u.local_article_id).unwrap();
        assert_eq!(detail.title, "Entry 101");
        assert!(detail.content_html.as_deref().unwrap().contains("world"));
        assert!(!detail.content_html.as_deref().unwrap().contains("script"));
        assert_eq!(detail.enclosures.len(), 1);
        assert_eq!(detail.enclosures[0].url, "https://cdn.example.org/a.mp3");
        // Local annotations are preserved across content updates and never touched by upsert.
        crate::db::set_read_later(&conn, u.local_article_id, true).unwrap();
        crate::db::set_article_tag(&conn, u.local_article_id, crate::db::create_tag(&conn, "keep").unwrap(), true).unwrap();
        crate::db::insert_highlight(&conn, &crate::db::NewHighlight { article_id: u.local_article_id, quote: "Hello", prefix: "", suffix: "", text_offset: 0, color: "yellow", note: "n" }).unwrap();
        let a2 = entry(101, "<p>Changed <b>content</b></p>", "unread", false);
        let u2 = repository::upsert_entry(&conn, "acc-1", 1, &a2).unwrap();
        assert!(!u2.inserted && u2.content_changed);
        let d2 = crate::db::get_article(&conn, u.local_article_id).unwrap();
        assert!(d2.content_html.as_deref().unwrap().contains("Changed"));
        assert!(d2.read_later);
        assert_eq!(d2.tags.len(), 1);
        assert_eq!(crate::db::list_highlights(&conn, u.local_article_id).unwrap().len(), 1);
        let rev: i64 = conn.query_row("SELECT content_revision FROM miniflux_rest_entry_links WHERE remote_entry_id = 101", [], |r| r.get(0)).unwrap();
        assert_eq!(rev, 2);
        // FTS updated to new authoritative content.
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM articles_fts WHERE articles_fts MATCH 'Changed'", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
        // Binding revision mismatch refuses to write.
        assert!(repository::upsert_entry(&conn, "acc-1", 99, &a).is_err());
    }

    #[test]
    fn same_url_can_exist_for_local_and_rest_and_rules_never_touch_rest() {
        let conn = db();
        account(&conn);
        let local_feed = crate::db::insert_feed(&conn, "https://rss.example.org/feed.xml", None, "Local", None, crate::models::SourceType::Rss, None).unwrap();
        let local_art = crate::db::upsert_article(&conn, local_feed, &crate::db::NewArticle { guid: "local-1".into(), url: Some("https://site.example.org/101".into()), title: "Local same URL".into(), author: None, summary: None, content_html: Some("<p>local</p>".into()), body_text: "local".into(), image_url: None, published_at: None, enclosures: vec![] }, true, &[]).unwrap();
        assert!(local_art);
        let e = entry(101, "<p>REST content</p>", "unread", false);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &e).unwrap();
        assert!(u.inserted);
        // Legacy partial unique index allows REST URL equal to local URL; REST rows are not unique by URL.
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM feeds WHERE feed_url = 'https://rss.example.org/feed.xml' AND content_source IN ('local','miniflux_rest')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 2);
        // REST article hidden from URL-based legacy reconciliation.
        assert_eq!(crate::db::article_id_by_url(&conn, "https://site.example.org/101").unwrap(), Some(1));
        // Rules/backfill only touch local rows and never mark REST rows or delete them.
        let res = crate::db::apply_rule_to_existing(&conn, None, "title", "Entry", "star").unwrap();
        assert_eq!(res, 0);
        let read: i64 = conn.query_row("SELECT is_starred FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        assert_eq!(read, 0);
        let res = crate::db::apply_rule_to_existing(&conn, None, "title", "Local", "skip").unwrap();
        assert_eq!(res, 1);
        let still: i64 = conn.query_row("SELECT COUNT(*) FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        assert_eq!(still, 1);
        assert!(crate::db::set_extracted_html(&conn, u.local_article_id, "<p>no</p>", None).is_err());
        assert!(crate::db::set_read(&conn, u.local_article_id, true).is_err());
        assert!(crate::db::delete_feed(&conn, local_feed).is_ok());
        // local feed deletion doesn't touch REST
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get::<_, i64>(0)).unwrap(), 1);
    }

    #[test]
    fn rest_derived_caches_respect_content_revision_and_ignore_extracted() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>Authoritative one</p>", "unread", false)).unwrap();
        let aid = u.local_article_id;
        // Legacy direct write to translated_html/ai_summary columns is not served for REST.
        conn.execute("UPDATE articles SET extracted_html = '<p>LEGACY SHOULD BE IGNORED full extracted page</p>', translated_html = '<p>legacy translation</p>', translated_lang = 'zh', ai_summary = 'legacy summary' WHERE id = ?1", [aid]).unwrap();
        let d = crate::db::get_article(&conn, aid).unwrap();
        assert!(d.extracted_html.is_none());
        assert!(d.ai_summary.is_none());
        assert!(d.translated_html.is_none());
        let (_, text) = crate::db::article_text(&conn, aid).unwrap();
        assert!(text.contains("Authoritative one"));
        assert!(!text.contains("LEGACY"));
        // A versioned authoritative cache written through the REST cache API is
        // served while revision+binding match and its legacy mirrored columns are cleared.
        crate::db::set_ai_summary(&conn, aid, "summary v1").unwrap();
        crate::db::set_translation(&conn, aid, "<p>译文</p>", "zh").unwrap();
        let d = crate::db::get_article(&conn, aid).unwrap();
        assert_eq!(d.ai_summary.as_deref(), Some("summary v1"));
        assert_eq!(d.translated_lang.as_deref(), Some("zh"));
        assert!(d.translated_html.is_some());
        // Content changes -> versioned caches no longer match and are not served.
        repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>Authoritative two changed</p>", "unread", false)).unwrap();
        let d = crate::db::get_article(&conn, aid).unwrap();
        assert!(d.ai_summary.is_none());
        assert!(d.translated_html.is_none());
        // A later re-generation is still keyed by the new revision and is safe.
        crate::db::set_ai_summary(&conn, aid, "summary v2").unwrap();
        let d = crate::db::get_article(&conn, aid).unwrap();
        assert_eq!(d.ai_summary.as_deref(), Some("summary v2"));
        let (_, text) = crate::db::article_text(&conn, aid).unwrap();
        assert!(text.contains("Authoritative two"));
        assert!(!text.contains("LEGACY"));
    }

    #[test]
    fn temporary_cache_is_bounded_in_memory_only_and_keyed_by_revision() {
        let mut conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>authoritative</p>", "unread", false)).unwrap();
        let before: String = conn.query_row("SELECT content_html FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        let mut cache = TempExtractionCache::new();
        assert!(cache.is_empty());
        let k = temp_extract::cache_key("acc-1", u.local_article_id, 1, 1, "https://site.example.org/101", "readability");
        cache.insert(k.clone(), temp_extract::finalize_for_cache(temp_extract::TempExtraction { source: "temporary".into(), html: "<p>full temp</p>".into(), url: "x".into(), extraction_method: "readability".into(), bytes: 0 }));
        assert!(cache.get(&k).is_some());
        assert_eq!(cache.len(), 1);
        // Different content revision -> separate key, no stale hit.
        let k2 = temp_extract::cache_key("acc-1", u.local_article_id, 1, 2, "https://site.example.org/101", "readability");
        assert!(cache.get(&k2).is_none());
        // DB authoritative content unchanged by temporary results.
        let after: String = conn.query_row("SELECT content_html FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        assert_eq!(before, after);
        // Eviction by count.
        for i in 0..50 { let key = temp_extract::cache_key("acc-1", 5000 + i, 1, 1, "u", "m"); cache.insert(key, temp_extract::TempExtraction { source: "temporary".into(), html: "x".into(), url: "u".into(), extraction_method: "m".into(), bytes: 1 }); }
        assert!(cache.len() <= 30);
        assert!(temp_extract::rest_auto_extract_allowed(false, "extracted", true) == false);
        assert!(temp_extract::rest_auto_extract_allowed(true, "reader", true) == false);
        assert!(temp_extract::rest_auto_extract_allowed(true, "extracted", true) == true);
        let _ = &mut conn;
    }

    #[tokio::test]
    async fn outbox_ack_then_remote_change_diverges_without_auto_rewrite() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let (aid, _, _, intent) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        assert!(intent.desired_value);
        // Duplicate attempt can't be claimed while in flight.
        assert!(states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().is_none());
        states::complete_attempt(&conn, "acc-1", aid, "applied", None, now_ts(), 0).unwrap();
        let after = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(after.delivery_state, "acknowledged");
        // External client flips it back to unread before verification.
        let seq = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "read", false, seq, now_ts()).unwrap();
        let after = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(after.delivery_state, "diverged");
        // No automatic resend.
        assert!(states::claimable_intents(&conn, "acc-1", now_ts()).unwrap().is_empty());
        // Local projection remains as user wanted pending explicit decision.
        let r: i64 = conn.query_row("SELECT is_read FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        assert_eq!(r, 1);
        // Explicit accept_remote adopts server value and removes intent.
        states::resolve_conflict(&conn, "acc-1", 101, "read", "accept_remote").unwrap();
        assert!(states::get_intent(&conn, "acc-1", 101, "read").unwrap().is_none());
        let r: i64 = conn.query_row("SELECT is_read FROM articles WHERE id = ?1", [u.local_article_id], |r| r.get(0)).unwrap();
        assert_eq!(r, 0);
    }

    #[test]
    fn outbox_new_revision_is_released_by_post_ack_readback_and_sends_latest() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let (attempt1, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        // User flips to unread while rev1 in flight: local projection updates, but new intent is paused_uncertain and not claimable.
        states::set_read(&conn, u.local_article_id, false).unwrap();
        let intent = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert!(!intent.desired_value);
        assert_eq!(intent.delivery_state, "paused_uncertain");
        assert!(states::claimable_intents(&conn, "acc-1", now_ts()).unwrap().is_empty());
        assert!(states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().is_none());
        // A read started before the ACK must not be able to release the gate.
        let stale_seq = states::allocate_request_seq(&conn).unwrap();
        // rev1 returns applied: still blocked pending read-back; not sent.
        states::complete_attempt(&conn, "acc-1", attempt1, "applied", None, now_ts(), 0).unwrap();
        let after_ack = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(after_ack.delivery_state, "paused_uncertain");
        assert_eq!(after_ack.ack_revision, Some(1), "the old ACK must stay attached to the superseded intent");
        assert_eq!(after_ack.ack_value, Some(true));
        assert!(states::claimable_intents(&conn, "acc-1", now_ts()).unwrap().is_empty());
        states::apply_readback(&conn, "acc-1", 101, "read", true, stale_seq, now_ts()).unwrap();
        assert_eq!(states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap().delivery_state, "paused_uncertain");
        // Read-back shows the server has the old acked value. That confirms the
        // old write; the newer desired value is now claimable without user action.
        let seq = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "read", true, seq, now_ts()).unwrap();
        let intent = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(intent.delivery_state, "pending");
        assert!(!intent.desired_value);
        let (a2, _, _, i2) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        assert!(!i2.desired_value);
        assert!(a2 > 0);
        // The latest revision now goes through the normal ACK -> read-back -> verified path.
        states::complete_attempt(&conn, "acc-1", a2, "applied", None, now_ts(), 0).unwrap();
        let verified_ack = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(verified_ack.delivery_state, "acknowledged");
        let seq2 = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "read", false, seq2, now_ts()).unwrap();
        assert!(states::get_intent(&conn, "acc-1", 101, "read").unwrap().is_none());
        assert!(!crate::db::get_article(&conn, u.local_article_id).unwrap().is_read);
    }

    #[test]
    fn set_field_after_ack_is_released_by_post_ack_readback() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let (a1, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        states::complete_attempt(&conn, "acc-1", a1, "applied", None, now_ts(), 0).unwrap();
        assert_eq!(states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap().delivery_state, "acknowledged");
        // Toggle before the acknowledged write is verified: keep the ACK evidence
        // but make the new desired value the one that eventually gets sent.
        states::set_read(&conn, u.local_article_id, false).unwrap();
        let waited = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(waited.delivery_state, "paused_uncertain");
        assert_eq!(waited.ack_revision, Some(1));
        assert!(states::claimable_intents(&conn, "acc-1", now_ts()).unwrap().is_empty());
        let seq = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "read", true, seq, now_ts()).unwrap();
        let pending = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(pending.delivery_state, "pending");
        assert!(!pending.desired_value);
        let claimed = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap();
        assert!(claimed.is_some(), "the latest revision must be sent without retry_local");
    }

    #[test]
    fn reconnect_rebases_pending_state_onto_new_binding_epoch() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        repository::record_pending(&conn, "acc-1", 202, "new_entries", "global", "unknown remote feed binding", 1, None, false, now_ts()).unwrap();
        repository::put_cursor(&conn, "acc-1", "global", "new_entries", 1, &serde_json::json!({"committed_high_id": 100})).unwrap();

        // The old reconnect path bumped the epoch and left the queue behind.
        conn.execute("UPDATE miniflux_rest_accounts SET binding_revision = 2 WHERE account_id = 'acc-1'", []).unwrap();
        assert!(states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().is_none(),
            "a stale binding epoch must remain blocked");

        let me = crate::miniflux_rest::MeDto { id: 1, username: "tester".into(), is_admin: false, timezone: None };
        let caps = crate::miniflux_rest::Capabilities {
            version: "2.3.6".into(), parsed: Some((2, 3, 6)), ids_endpoint: true,
            absolute_starred: true, fetch_content: true, supported: true, advisory_only: false,
        };
        crate::miniflux_rest::accounts::revalidate_existing_account(&conn, "acc-1", &me, &caps).unwrap();

        let account_rev: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = 'acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(account_rev, 3);
        let intent_rev: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_outbox WHERE account_id = 'acc-1' AND remote_entry_id = 101 AND field = 'read'", [], |r| r.get(0)).unwrap();
        assert_eq!(intent_rev, 3);
        let pending_rev: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_pending_entries WHERE account_id = 'acc-1' AND remote_entry_id = 202", [], |r| r.get(0)).unwrap();
        assert_eq!(pending_rev, 3);
        let cursor_rev: i64 = conn.query_row("SELECT binding_revision FROM miniflux_rest_cursors WHERE account_id = 'acc-1' AND task_kind = 'new_entries'", [], |r| r.get(0)).unwrap();
        assert_eq!(cursor_rev, 3);

        let claimed = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap();
        assert!(claimed.is_some(), "same-identity reconnect must resume pending outbox intents");
    }

    #[test]
    fn outbox_unknown_same_value_retries_after_deadline_but_new_different_value_is_gated() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let (attempt1, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        // Hard deadline passed: claimed -> unknown, intent pending for same-value retry.
        let n = states::expire_overdue_attempts(&conn, "acc-1", now_ts() + 20).unwrap();
        assert_eq!(n, 1);
        let attempt = conn.query_row("SELECT outcome FROM miniflux_rest_delivery_attempts WHERE attempt_id = ?1", [attempt1], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(attempt, "unknown");
        let claimable = states::claimable_intents(&conn, "acc-1", now_ts() + 30).unwrap();
        assert_eq!(claimable.len(), 1);
        // Same value absolute retry is allowed.
        let claimed = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts() + 30, 10).unwrap().unwrap();
        assert!(claimed.1.len() > 0);
        // A different new desired value while the old attempt is unknown and the new one is now sending cannot bypass.
        states::set_read(&conn, u.local_article_id, false).unwrap();
        let cur = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(cur.delivery_state, "paused_uncertain");
        assert!(states::claimable_intents(&conn, "acc-1", now_ts() + 100).unwrap().is_empty());
    }


    #[test]
    fn unknown_outcome_retry_budget_pauses_instead_of_looping_forever() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let t0 = now_ts();
        for round in 0..3i64 {
            let claimed = states::claim_intent(&conn, "acc-1", 101, "read", 1, t0 + round * 100, 10).unwrap();
            assert!(claimed.is_some(), "unknown same-value retry {round} must still be claimable before the budget is spent");
            assert_eq!(states::expire_overdue_attempts(&conn, "acc-1", t0 + round * 100 + 20).unwrap(), 1);
            let intent = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
            if round < 2 {
                assert_eq!(intent.delivery_state, "pending");
            } else {
                assert_eq!(intent.delivery_state, "paused_uncertain");
                assert_eq!(intent.conflict_count, 1);
                assert!(intent.next_retry_at.is_none());
            }
        }
        assert!(states::claimable_intents(&conn, "acc-1", t0 + 500).unwrap().is_empty());
        // The conflict stays visible and the explicit user retry can restart it.
        states::resolve_conflict(&conn, "acc-1", 101, "read", "retry_local").unwrap();
        assert_eq!(states::claimable_intents(&conn, "acc-1", t0 + 500).unwrap().len(), 1);
    }

    #[test]
    fn outbox_rejected_pauses_without_silent_retry_and_stale_attempt_preserves_new_revision() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        let (a1, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        states::complete_attempt(&conn, "acc-1", a1, "rejected", Some("401"), now_ts(), 1).unwrap();
        let intent = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(intent.delivery_state, "paused");
        assert!(states::claimable_intents(&conn, "acc-1", now_ts() + 1000).unwrap().is_empty());
        // New explicit intent after pause, then a late result of an old attempt cannot delete it.
        states::set_read(&conn, u.local_article_id, false).unwrap();
        let latest = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(latest.revision, 2);
        states::complete_attempt(&conn, "acc-1", a1, "applied", None, now_ts(), 0).unwrap();
        let still = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(still.revision, 2);
        assert!(!still.desired_value);
    }

    #[test]
    fn state_observation_does_not_override_pending_local_intent() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_starred(&conn, u.local_article_id, true).unwrap();
        let seq = states::allocate_request_seq(&conn).unwrap();
        states::observe_entry_state(&conn, "acc-1", 101, true, false, None, seq, now_ts()).unwrap();
        let d = crate::db::get_article(&conn, u.local_article_id).unwrap();
        assert!(d.is_starred, "pending local starred intent must win projection");
        assert!(d.is_read, "plain remote read observation with no intent wins");
    }

    #[test]
    fn mark_all_read_routes_per_article_and_never_server_account_sweep() {
        let conn = db();
        account(&conn);
        for id in [101i64, 102, 103] { repository::upsert_entry(&conn, "acc-1", 1, &entry(id, "<p>x</p>", "unread", false)).unwrap(); }
        let n = states::mark_all_read(&conn, &crate::models::ArticleQuery::All).unwrap();
        assert_eq!(n, 3);
        let intents = states::list_intents(&conn, "acc-1").unwrap();
        assert_eq!(intents.len(), 3);
        for i in &intents { assert!(i.desired_value); assert_eq!(i.field, "read"); assert_eq!(i.delivery_state, "pending"); }
        // Legacy db::mark_all_read only touches local rows.
        assert_eq!(crate::db::mark_all_read(&conn, &crate::models::ArticleQuery::All, true).unwrap(), 0);
    }

    #[test]
    fn mark_ids_read_only_touches_resolved_ids_and_keeps_rest_intents_per_article() {
        let conn = db();
        account(&conn);
        let r1 = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>1</p>", "unread", false)).unwrap().local_article_id;
        let r2 = repository::upsert_entry(&conn, "acc-1", 1, &entry(102, "<p>2</p>", "unread", false)).unwrap().local_article_id;
        let r3 = repository::upsert_entry(&conn, "acc-1", 1, &entry(103, "<p>3</p>", "unread", false)).unwrap().local_article_id;

        let local_feed = crate::db::insert_feed(&conn, "https://local.example/feed.xml", None, "Local", None, crate::models::SourceType::Rss, None).unwrap();
        let local = crate::db::NewArticle {
            guid: "local-1".into(),
            url: None,
            title: "Local".into(),
            author: None,
            summary: None,
            content_html: None,
            body_text: String::new(),
            image_url: None,
            published_at: None,
            enclosures: Vec::new(),
        };
        crate::db::upsert_article(&conn, local_feed, &local, false, &[]).unwrap();
        let local_id: i64 = conn.query_row("SELECT id FROM articles WHERE feed_id = ?1", params![local_feed], |r| r.get(0)).unwrap();

        // The snapshot selects one local article and two of three REST rows.
        let selected = [r1, local_id, r2];
        let changed = states::mark_ids_read_changed(&conn, &selected).unwrap();
        let mut sorted_changed = changed.clone();
        sorted_changed.sort_unstable();
        let mut sorted_selected = selected.to_vec();
        sorted_selected.sort_unstable();
        assert_eq!(sorted_changed, sorted_selected, "only the rows actually flipped are returned for in-place cache patching");
        assert!(crate::db::get_article(&conn, r1).unwrap().is_read);
        assert!(crate::db::get_article(&conn, r2).unwrap().is_read);
        assert!(crate::db::get_article(&conn, local_id).unwrap().is_read);
        assert!(!crate::db::get_article(&conn, r3).unwrap().is_read);
        let intents = states::list_intents(&conn, "acc-1").unwrap();
        assert_eq!(intents.len(), 2, "only selected REST rows get intents");
        let remote_ids: Vec<i64> = intents.iter().map(|i| i.remote_entry_id).collect();
        assert_eq!(remote_ids, vec![101, 102]);

        // A refresh adds another REST entry after the action captured its ids.
        // Replaying that captured snapshot neither includes the new row nor
        // creates duplicate intents for the already-read selection.
        let r4 = repository::upsert_entry(&conn, "acc-1", 1, &entry(104, "<p>4</p>", "unread", false)).unwrap().local_article_id;
        assert!(states::mark_ids_read_changed(&conn, &selected).unwrap().is_empty());
        assert!(!crate::db::get_article(&conn, r3).unwrap().is_read);
        assert!(!crate::db::get_article(&conn, r4).unwrap().is_read);
        assert_eq!(states::list_intents(&conn, "acc-1").unwrap().len(), 2);

        assert_eq!(states::mark_ids_read(&conn, &[r3, r4]).unwrap(), 2);
        assert!(crate::db::get_article(&conn, r3).unwrap().is_read);
        assert!(crate::db::get_article(&conn, r4).unwrap().is_read);
        assert_eq!(states::list_intents(&conn, "acc-1").unwrap().len(), 4);

        // View-wide commands also expose concrete changed ids (locals + REST)
        // so the client can update every cached row without a list refetch.
        let r5 = repository::upsert_entry(&conn, "acc-1", 1, &entry(105, "<p>5</p>", "unread", false)).unwrap().local_article_id;
        let changed_all = states::mark_all_read_changed(&conn, &crate::models::ArticleQuery::All).unwrap();
        assert_eq!(changed_all, vec![r5]);
    }

    #[test]
    fn stale_read_response_cannot_override_newer_ack_or_intent() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        // A pull read starts before the user marks the article read.
        let stale_seq = states::allocate_request_seq(&conn).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        // The stale observation (unread) arrives while local intent is pending.
        states::apply_readback(&conn, "acc-1", 101, "read", false, stale_seq, now_ts()).unwrap();
        let d = crate::db::get_article(&conn, u.local_article_id).unwrap();
        assert!(d.is_read, "pending local intent must survive an older observation");
        let (aid, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        states::complete_attempt(&conn, "acc-1", aid, "applied", None, now_ts(), 0).unwrap();
        // An observation that started BEFORE the ACK does not verify or diverge it.
        states::apply_readback(&conn, "acc-1", 101, "read", false, stale_seq + 1, now_ts()).unwrap();
        let i = states::get_intent(&conn, "acc-1", 101, "read").unwrap().unwrap();
        assert_eq!(i.delivery_state, "acknowledged");
        // A fresh post-ACK observation matching the desired value verifies it.
        let fresh_seq = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "read", true, fresh_seq, now_ts()).unwrap();
        assert!(states::get_intent(&conn, "acc-1", 101, "read").unwrap().is_none());
    }

    #[test]
    fn outbox_retry_same_value_after_unknown_and_ack_preserves_newer_revision() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_starred(&conn, u.local_article_id, true).unwrap();
        let (a1, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "starred", 1, now_ts(), 10).unwrap().unwrap();
        states::expire_overdue_attempts(&conn, "acc-1", now_ts() + 20).unwrap();
        // Same desired value is claimable again after deadline (absolute repeat).
        let (a2, _, _, i2) = states::claim_intent(&conn, "acc-1", 101, "starred", 1, now_ts() + 20, 10).unwrap().unwrap();
        assert!(i2.desired_value);
        assert!(a2 > a1);
        // First attempt resolves unknown->not_applied; second applied.
        states::complete_attempt(&conn, "acc-1", a1, "not_applied", None, now_ts() + 21, 0).unwrap();
        states::complete_attempt(&conn, "acc-1", a2, "applied", None, now_ts() + 22, 0).unwrap();
        let i = states::get_intent(&conn, "acc-1", 101, "starred").unwrap().unwrap();
        assert_eq!(i.delivery_state, "acknowledged");
        assert_eq!(i.ack_revision, Some(i.revision));
        // Revision remains monotonic after verified dequeue.
        let seq = states::allocate_request_seq(&conn).unwrap();
        states::apply_readback(&conn, "acc-1", 101, "starred", true, seq, now_ts() + 23).unwrap();
        assert!(states::get_intent(&conn, "acc-1", 101, "starred").unwrap().is_none());
        let rev: i64 = conn.query_row("SELECT starred_revision FROM miniflux_rest_entry_links WHERE account_id='acc-1' AND remote_entry_id=101", [], |r| r.get(0)).unwrap();
        assert_eq!(rev, 1);
        states::set_starred(&conn, u.local_article_id, false).unwrap();
        let rev2: i64 = conn.query_row("SELECT starred_revision FROM miniflux_rest_entry_links WHERE account_id='acc-1' AND remote_entry_id=101", [], |r| r.get(0)).unwrap();
        assert_eq!(rev2, 2);
    }

    #[test]
    fn lifecycle_archive_cleanup_retains_identity_and_reimports_on_return() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        repository::set_visibility(&conn, "acc-1", 101, "archived").unwrap();
        states::set_starred(&conn, u.local_article_id, true).unwrap();
        assert!(repository::cleanup_archived_entry(&conn, "acc-1", 101).is_err(), "starred+intent protects");
        states::resolve_conflict(&conn, "acc-1", 101, "starred", "accept_remote").unwrap();
        crate::db::set_starred_local_for_test(&conn, u.local_article_id, false);
        repository::cleanup_archived_entry(&conn, "acc-1", 101).unwrap();
        let (local, vis, cache): (Option<i64>, String, String) = conn.query_row("SELECT local_article_id, visibility_state, local_cache_state FROM miniflux_rest_entry_links WHERE remote_entry_id=101", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!(local, None);
        assert_eq!(vis, "archived");
        assert_eq!(cache, "evicted");
        // Same remote id reappears as present: full mirror re-imports under a new local id, identity row reused.
        let u2 = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>back</p>", "unread", false)).unwrap();
        assert!(u2.inserted && u2.content_changed);
        assert!(u2.local_article_id > 0);
        assert_eq!(repository::cleanup_archived_entry(&conn, "acc-1", 101).is_err(), true);
        let cnt: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_entry_links WHERE remote_entry_id=101", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 1);
    }

    #[test]
    fn auto_sync_schedule_respects_enabled_interval_and_due_time() {
        let conn = db();
        account(&conn);
        // Fresh test account is created disabled by test_insert_account? It inserts enabled=1, auto_sync default 0.
        let due_now = |c: &Connection| crate::miniflux_rest::accounts::due_accounts(c, 10_000_000_000 + 1000).unwrap();
        assert!(due_now(&conn).is_empty(), "auto_sync defaults off; scheduler must not fetch unexpectedly");
        let acc = crate::miniflux_rest::accounts::set_auto_sync(&conn, "acc-1", true, Some(2)).unwrap();
        assert!(acc.auto_sync);
        assert_eq!(acc.sync_interval_min, 5, "interval clamped to minimum 5 minutes");
        // Never-synced account (last_success_at NULL) is due immediately.
        assert_eq!(due_now(&conn).len(), 1);
        crate::miniflux_rest::accounts::mark_ok(&conn, "acc-1").unwrap();
        // After success it is no longer due until the interval elapses.
        let next: Option<i64> = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert!(next.is_some());
        assert!(crate::miniflux_rest::accounts::due_accounts(&conn, next.unwrap() - 1).unwrap().is_empty());
        assert_eq!(crate::miniflux_rest::accounts::due_accounts(&conn, next.unwrap()).unwrap().len(), 1);
        // Disabling removes it from due selection.
        crate::miniflux_rest::accounts::set_auto_sync(&conn, "acc-1", false, Some(10)).unwrap();
        assert!(crate::miniflux_rest::accounts::due_accounts(&conn, next.unwrap() + 100).unwrap().is_empty());
        // Authentication-blocked accounts are never scheduled.
        crate::miniflux_rest::accounts::set_auto_sync(&conn, "acc-1", true, Some(10)).unwrap();
        crate::miniflux_rest::accounts::mark_auth_failed(&conn, "acc-1").unwrap();
        assert!(crate::miniflux_rest::accounts::due_accounts(&conn, next.unwrap() + 100000).unwrap().is_empty());
    }

    #[test]
    fn maintenance_checkpoints_are_due_after_design_intervals() {
        let conn = db();
        account(&conn);
        let now = 100_000i64;
        assert!(crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now).unwrap());
        assert!(crate::miniflux_rest::accounts::is_membership_check_due(&conn, "acc-1", now).unwrap());
        crate::miniflux_rest::accounts::mark_state_reconciled_at(&conn, "acc-1", now).unwrap();
        crate::miniflux_rest::accounts::mark_membership_checked_at(&conn, "acc-1", now).unwrap();
        assert!(!crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now + 44 * 60).unwrap());
        assert!(crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now + 45 * 60).unwrap());
        assert!(!crate::miniflux_rest::accounts::is_membership_check_due(&conn, "acc-1", now + 23 * 3600).unwrap());
        assert!(crate::miniflux_rest::accounts::is_membership_check_due(&conn, "acc-1", now + 24 * 3600).unwrap());
    }

    #[test]
    fn lease_is_not_stolen_while_another_owner_is_alive_but_renews_and_takes_over_when_expired() {
        let conn = db();
        account(&conn);
        conn.execute("DELETE FROM miniflux_rest_task_leases", []).unwrap();
        let t0 = states::now_ts();
        let t1 = crate::miniflux_rest::repository::acquire_lease(&conn, "acc-1", "owner-a", 90, t0).unwrap().unwrap();
        // Alive lease: another process gets None (busy); same owner gets same token.
        assert!(crate::miniflux_rest::repository::acquire_lease(&conn, "acc-1", "owner-b", 90, t0 + 10).unwrap().is_none());
        assert_eq!(crate::miniflux_rest::repository::acquire_lease(&conn, "acc-1", "owner-a", 90, t0 + 10).unwrap(), Some(t1));
        // Renewal by the owner extends it; wrong token cannot renew.
        assert!(crate::miniflux_rest::repository::renew_lease(&conn, "acc-1", "owner-a", t1, 90, t0 + 60).unwrap());
        assert!(!crate::miniflux_rest::repository::renew_lease(&conn, "acc-1", "owner-a", t1 + 1, 90, t0 + 60).unwrap());
        assert!(crate::miniflux_rest::repository::lease_is_current(&conn, "acc-1", t1, t0 + 140).unwrap());
        // After expiry another owner may take over and gets a higher fencing token.
        let t2 = crate::miniflux_rest::repository::acquire_lease(&conn, "acc-1", "owner-b", 90, t0 + 151).unwrap().unwrap();
        assert_eq!(t2, t1 + 1);
        assert!(!crate::miniflux_rest::repository::lease_is_current(&conn, "acc-1", t1, t0 + 151).unwrap());
        crate::miniflux_rest::repository::release_lease(&conn, "acc-1", "owner-b", t2).unwrap();
        assert!(crate::miniflux_rest::repository::acquire_lease(&conn, "acc-1", "owner-c", 90, t0 + 152).unwrap().is_some());
    }

    #[test]
    fn fencing_token_is_enforced_at_intent_claim_and_completion() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        states::set_read(&conn, u.local_article_id, true).unwrap();
        // Rotate the active lease to another fencing token: the fixture's old
        // token 1 must not be allowed to claim a new outbox request.
        conn.execute("UPDATE miniflux_rest_task_leases SET fencing_token = 2, lease_until = ?1 WHERE account_id = 'acc-1'", params![now_ts() + 3600]).unwrap();
        let err = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap_err();
        assert!(err.to_string().contains("restLeaseLost"), "stale worker claim must be rejected: {err}");
        // Restore token 1, claim normally, then rotate the lease again before the
        // HTTP result could be recorded: completion must also be fenced.
        conn.execute("UPDATE miniflux_rest_task_leases SET fencing_token = 1 WHERE account_id = 'acc-1'", []).unwrap();
        let (attempt, _, _, _) = states::claim_intent(&conn, "acc-1", 101, "read", 1, now_ts(), 10).unwrap().unwrap();
        conn.execute("UPDATE miniflux_rest_task_leases SET fencing_token = 2 WHERE account_id = 'acc-1'", []).unwrap();
        let err = states::complete_attempt(&conn, "acc-1", attempt, "applied", None, now_ts(), 0).unwrap_err();
        assert!(err.to_string().contains("restLeaseLost"), "stale worker completion must be rejected: {err}");
        let outcome: String = conn.query_row("SELECT outcome FROM miniflux_rest_delivery_attempts WHERE attempt_id = ?1", params![attempt], |r| r.get(0)).unwrap();
        assert_eq!(outcome, "claimed", "fenced completion leaves the durable attempt untouched");
    }

    #[test]
    fn clear_account_data_handles_category_fk_order_and_removes_only_owned_folders() {
        let conn = db();
        account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "<p>x</p>", "unread", false)).unwrap();
        assert!(u.inserted);
        let folder_count: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_category_links WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(folder_count, 1);
        crate::miniflux_rest::accounts::clear_account_data(&conn, "acc-1").unwrap();
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM miniflux_rest_accounts", [], |r| r.get(0)).unwrap(), 0);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM miniflux_rest_category_links", [], |r| r.get(0)).unwrap(), 0);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM feeds", [], |r| r.get(0)).unwrap(), 0);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM folders", [], |r| r.get(0)).unwrap(), 0);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM articles", [], |r| r.get(0)).unwrap(), 0);
    }

    #[test]
    fn sync_runs_drive_real_backoff_and_retry_after_and_redact_errors() {
        let conn = db();
        account(&conn);
        let now = now_ts();
        let r1 = crate::miniflux_rest::accounts::begin_sync_run(&conn, "acc-1", "scheduled", now).unwrap();
        crate::miniflux_rest::accounts::finish_sync_run(&conn, r1, "failed", "{}", Some("boom X-Auth-Token: supersecret")).unwrap();
        let stored: String = conn.query_row("SELECT safe_error FROM miniflux_rest_sync_runs WHERE run_id = ?1", params![r1], |r| r.get(0)).unwrap();
        assert!(!stored.contains("supersecret"));
        crate::miniflux_rest::accounts::mark_sync_failure(&conn, "acc-1", "boom").unwrap();
        let next1: i64 = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(next1, now + 300, "first real failure gets the initial 5-minute backoff");
        // A successful run resets the consecutive-failure step.
        let rs = crate::miniflux_rest::accounts::begin_sync_run(&conn, "acc-1", "scheduled", now).unwrap();
        crate::miniflux_rest::accounts::finish_sync_run(&conn, rs, "succeeded", "{\"new_entries\":1}", None).unwrap();
        let r2 = crate::miniflux_rest::accounts::begin_sync_run(&conn, "acc-1", "scheduled", now).unwrap();
        crate::miniflux_rest::accounts::finish_sync_run(&conn, r2, "failed", "{}", Some("boom")).unwrap();
        crate::miniflux_rest::accounts::mark_sync_failure(&conn, "acc-1", "boom").unwrap();
        let next2: i64 = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(next2, now + 300, "a success resets exponential backoff");
        let r3 = crate::miniflux_rest::accounts::begin_sync_run(&conn, "acc-1", "scheduled", now).unwrap();
        crate::miniflux_rest::accounts::finish_sync_run(&conn, r3, "failed", "{}", Some("boom")).unwrap();
        crate::miniflux_rest::accounts::mark_sync_failure(&conn, "acc-1", "boom").unwrap();
        let next3: i64 = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(next3, now + 600, "second consecutive failure doubles the backoff");
        // Retry-After from a 429 overrides the exponential default.
        let r4 = crate::miniflux_rest::accounts::begin_sync_run(&conn, "acc-1", "scheduled", now).unwrap();
        crate::miniflux_rest::accounts::finish_sync_run(&conn, r4, "failed", "{}", Some("restRateLimited: slow retry_after=120")).unwrap();
        crate::miniflux_rest::accounts::mark_sync_failure(&conn, "acc-1", "restRateLimited: slow retry_after=120").unwrap();
        let next4: i64 = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(next4, now + 120);
        let attempt: i64 = conn.query_row("SELECT last_sync_attempt_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert_eq!(attempt, now);
        let runs: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_sync_runs", [], |r| r.get(0)).unwrap();
        assert_eq!(runs, 5, "begin/finish persist every run");
    }


    #[test]
    fn state_reconcile_interval_setting_is_respected() {
        let conn = db();
        account(&conn);
        let now = 100_000i64;
        crate::miniflux_rest::accounts::mark_state_reconciled_at(&conn, "acc-1", now).unwrap();
        crate::db::set_setting(&conn, "rest_state_reconcile_interval_min", "120").unwrap();
        assert!(!crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now + 119 * 60).unwrap());
        assert!(crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now + 120 * 60).unwrap());
        // Out-of-range values are clamped to the safe configurable bounds.
        crate::db::set_setting(&conn, "rest_state_reconcile_interval_min", "1").unwrap();
        assert!(!crate::miniflux_rest::accounts::is_state_reconcile_due(&conn, "acc-1", now + 4 * 60).unwrap());
    }


    #[test]
    fn pause_flag_excludes_account_from_scheduled_due_accounts() {
        let conn = db();
        account(&conn);
        crate::miniflux_rest::accounts::set_auto_sync(&conn, "acc-1", true, Some(10)).unwrap();
        assert_eq!(crate::miniflux_rest::accounts::due_accounts(&conn, now_ts()).unwrap().len(), 1);
        crate::miniflux_rest::accounts::set_sync_paused(&conn, "acc-1", true).unwrap();
        assert!(crate::miniflux_rest::accounts::due_accounts(&conn, now_ts()).unwrap().is_empty());
        crate::miniflux_rest::accounts::request_sync_cancel(&conn, "acc-1").unwrap();
        let (paused, cancel) = crate::miniflux_rest::accounts::sync_control_flags(&conn, "acc-1").unwrap();
        assert!(paused && cancel);
        crate::miniflux_rest::accounts::set_sync_paused(&conn, "acc-1", false).unwrap();
        let (paused, cancel) = crate::miniflux_rest::accounts::sync_control_flags(&conn, "acc-1").unwrap();
        assert!(!paused && !cancel, "resume clears a pending cancel and makes the account due immediately");
        let next: Option<i64> = conn.query_row("SELECT next_sync_at FROM miniflux_rest_accounts WHERE account_id='acc-1'", [], |r| r.get(0)).unwrap();
        assert!(next.is_none());
        assert_eq!(crate::miniflux_rest::accounts::due_accounts(&conn, now_ts()).unwrap().len(), 1);
    }

}
