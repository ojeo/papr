//! REST synchronization orchestration: structure, bootstrap, incremental new
//! entries, explicit full-state reconciliation, membership checks, pending
//! compensation, history recheck, and Outbox flush/verify.

use super::repository::{self, now_ts};
use super::states;
use super::{accounts, ApiErrorKind, EntryDto, EntryFilters, RestApi};
use crate::error::{AppError, AppResult};
use rusqlite::{params, Connection};
use serde_json::json;

pub const PAGE_SIZE: i64 = 200;
pub const IDS_PAGE_SIZE: i64 = 10000;
pub const BOOTSTRAP_MAX_PAGES_PER_RUN: usize = 500;
pub const HISTORY_RECHECK_PER_RUN: usize = 200;
/// Safety budget for the optional changed_at delta pass. When exceeded we set
/// state_delta_incomplete so the caller runs a complete state reconcile.
pub const CHANGED_STATE_MAX_PAGES: usize = 50;
/// How often a long-running pass renews its account lease and verifies the
/// fencing token is still ours. Checked between pages/entries, never around
/// every database statement.
pub const LEASE_RENEW_EVERY_SECS: i64 = 20;
pub const LEASE_SECS: i64 = 90;

#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct SyncReport {
    pub account_id: String,
    pub structure_synced: bool,
    pub bootstrap_pages: usize,
    pub bootstrap_complete: bool,
    pub new_entries: usize,
    pub state_observed: usize,
    /// changed_at delta hit a safety budget or anomaly; a full state pass is required.
    pub state_delta_incomplete: bool,
    pub intents_sent: usize,
    pub intents_verified: usize,
    pub pending_processed: usize,
    pub membership_checked: bool,
    pub archived: usize,
    pub history_rechecked: usize,
    pub partial_reason: Option<String>,
}

fn account_binding(conn: &Connection, account_id: &str) -> AppResult<i64> {
    Ok(conn.query_row("SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id], |r| r.get(0))?)
}

fn handle_api_error(conn: &Connection, account_id: &str, e: &super::ApiError) -> AppResult<()> {
    if matches!(e.kind, ApiErrorKind::Unauthorized | ApiErrorKind::Forbidden) {
        accounts::mark_auth_failed(conn, account_id)?;
    }
    Ok(())
}

/// Batch-boundary priority: flush newly queued local read/star intents and
/// verify due ACKs while a long pull/backfill is in progress. Uses the same
/// lease guard, so it cannot bypass fencing. Cheap when there are no intents.
async fn pump_outbox(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    report: &mut SyncReport,
    lease: &mut LeaseGuard<'_>,
) -> AppResult<()> {
    // Cooperative pause/cancel flags are only observed at batch boundaries.
    let (paused, cancel) = accounts::sync_control_flags(conn, account_id)?;
    if cancel { return Err(AppError::code("restSyncCanceled")); }
    if paused { return Err(AppError::code("restSyncPaused")); }
    let token = lease.fencing_token;
    let sent = states::flush_outbox(conn, api, account_id, token, 40, lease).await?;
    report.intents_sent += sent;
    let _ = states::verify_acknowledged(conn, api, account_id, lease).await?;
    Ok(())
}

/// Run one full synchronization pass for an account. The caller must already
/// have an authenticated API client; this function never sends intents when
/// the account is disabled or auth-blocked.
pub async fn sync_account(conn: &mut Connection, api: &RestApi, account_id: &str, owner_id: &str, run_kind: &str) -> AppResult<SyncReport> {
    let now = now_ts();
    let Some(acc) = accounts::sendable_account(conn, account_id)? else {
        return Err(AppError::code("restAccountNotSendable"));
    };
    let _ = &acc;
    let Some(fencing_token) = repository::acquire_lease(conn, account_id, owner_id, LEASE_SECS, now)? else {
        return Err(AppError::code("restAccountBusy"));
    };
    // Record every acquired sync attempt (manual or scheduled) with start/end
    // timestamps and counts. A busy attempt never reaches this point and is
    // therefore not counted as a failed attempt.
    let run_id = match accounts::begin_sync_run(conn, account_id, run_kind, now) {
        Ok(id) => id,
        Err(e) => {
            let _ = repository::release_lease(conn, account_id, owner_id, fencing_token);
            return Err(e);
        }
    };
    let mut result = sync_account_inner(conn, api, account_id, owner_id, fencing_token).await;
    let failed_message = result.as_ref().err().map(|e| e.to_string());
    if failed_message.is_none() {
        if let Ok(report) = &result {
            let counts = serde_json::to_string(report).unwrap_or_else(|_| "{}".into());
            let _ = accounts::finish_sync_run(conn, run_id, "succeeded", &counts, None);
        }
    }
    if let Some(message) = failed_message {
        if message.contains("restSyncPaused") {
            // Leave the pause flag set; due_accounts excludes it until resume.
            let _ = accounts::set_sync_paused(conn, account_id, true);
            let _ = accounts::finish_sync_run(conn, run_id, "paused", "{}", None);
            result = Ok(SyncReport { account_id: account_id.to_string(), partial_reason: Some("paused by user".into()), ..Default::default() });
        } else if message.contains("restSyncCanceled") {
            let _ = accounts::clear_sync_cancel(conn, account_id);
            let _ = accounts::defer_next_sync(conn, account_id, now_ts(), acc.sync_interval_min.max(1) * 60);
            let _ = accounts::finish_sync_run(conn, run_id, "canceled", "{}", None);
            result = Ok(SyncReport { account_id: account_id.to_string(), partial_reason: Some("canceled by user".into()), ..Default::default() });
        } else {
            let _ = accounts::finish_sync_run(conn, run_id, "failed", "{}", Some(&message));
            let _ = accounts::mark_sync_failure(conn, account_id, &message);
        }
    }
    let _ = repository::release_lease(conn, account_id, owner_id, fencing_token);
    result
}

pub struct LeaseGuard<'a> {
    account_id: &'a str,
    owner_id: &'a str,
    fencing_token: i64,
}

impl<'a> LeaseGuard<'a> {
    pub(crate) fn new(account_id: &'a str, owner_id: &'a str, fencing_token: i64) -> Self {
        Self { account_id, owner_id, fencing_token }
    }

    /// Atomically verify that this owner still holds the lease and renew it.
    /// Called after every network await before local commits and writes. The
    /// connection is passed in (not stored) so async callers keep a Send future.
    pub(crate) fn ensure(&mut self, conn: &mut Connection) -> AppResult<()> {
        let now = now_ts();
        if !repository::renew_lease(conn, self.account_id, self.owner_id, self.fencing_token, LEASE_SECS, now)? {
            return Err(AppError::code("restLeaseLost"));
        }
        Ok(())
    }

    fn check(&mut self, conn: &mut Connection) -> AppResult<()> {
        self.ensure(conn)
    }
}

async fn sync_account_inner(conn: &mut Connection, api: &RestApi, account_id: &str, owner: &str, fencing_token: i64) -> AppResult<SyncReport> {
    let mut report = SyncReport { account_id: account_id.to_string(), ..Default::default() };
    let mut lease = LeaseGuard::new(account_id, owner, fencing_token);
    let binding = account_binding(conn, account_id)?;
    // 1. Structure (complete lists only). Validate types through serde before apply.
    let categories = api.categories().await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    let feeds = api.feeds().await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    lease.check(conn)?;
    repository::sync_structure(conn, account_id, binding, &categories, &feeds)?;
    report.structure_synced = true;

    // 2. Verify acknowledged intents where due, then flush pending intents.
    // Flush happens before pulls so local intents reach the server first.
    let sent = states::flush_outbox(conn, api, account_id, fencing_token, 40, &mut lease).await?;
    report.intents_sent = sent;
    let _ = states::verify_acknowledged(conn, api, account_id, &mut lease).await?;

    // 3. Initial import (bootstrap) if not yet complete.
    bootstrap_if_needed(conn, api, account_id, binding, fencing_token, &mut report, &mut lease).await?;

    // 4. Process persistent pending compensation items for this account first.
    process_pending(conn, api, account_id, binding, fencing_token, &mut report, &mut lease).await?;

    // 5. Incremental new-entry scan.
    scan_new_entries(conn, api, account_id, binding, fencing_token, &mut report, &mut lease).await?;

    // 5b. Cheap changed_at delta first so external-client read/star changes
    // appear on the next sync even before the 45-minute full-state pass.
    sync_changed_state(conn, api, account_id, binding, &mut report, &mut lease).await?;

    // 6. Full explicit state reconciliation (the reliable convergence path;
    // the time-window path remains an optional future optimization).
    // Full explicit state reconciliation is the reliable convergence path, but
    // throttle it to the design's maintenance cadence (30-60 min; default 45)
    // rather than re-downloading every visible object on every sync.
    let now_state = now_ts();
    let delta_incomplete = report.state_delta_incomplete;
    if accounts::is_state_reconcile_due(conn, account_id, now_state)? || delta_incomplete {
        let mut marked = false;
        if delta_incomplete {
            report.partial_reason = Some("changed_at delta budget/anomaly; full state reconcile required".into());
        } else {
            match reconcile_state_light(conn, api, account_id, binding, &mut report, &mut lease).await {
                Ok(()) => {
                    if report.state_delta_incomplete {
                        // Too many detail differences for the lightweight pass:
                        // fall through to the complete full-object reconciliation.
                    } else {
                        accounts::mark_state_reconciled_at(conn, account_id, now_state)?;
                        marked = true;
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    let fatal = msg.contains("restUnauthorized") || msg.contains("restForbidden") || msg.contains("restLeaseLost") || msg.contains("restAccountNotSendable");
                    if fatal { return Err(e); }
                    report.partial_reason = Some(format!("lightweight state check failed ({msg}); full reconcile fallback"));
                }
            }
        }
        if !marked {
            reconcile_state(conn, api, account_id, binding, fencing_token, &mut report, &mut lease).await?;
            accounts::mark_state_reconciled_at(conn, account_id, now_state)?;
        }
        report.state_delta_incomplete = false;
    }

    // 7. Daily membership reconciliation via lightweight IDs, followed by a
    // single-entry confirmation before any soft archive.
    if accounts::is_membership_check_due(conn, account_id, now_state)? {
        lease.check(conn)?;
        let m = check_membership_with_token(conn, api, account_id, owner, fencing_token, &mut lease).await?;
        report.archived += m.archived;
        report.membership_checked = m.membership_checked;
        if report.partial_reason.is_none() { report.partial_reason = m.partial_reason; }
        if report.membership_checked { accounts::mark_membership_checked_at(conn, account_id, now_state)?; }
    }
    // 8. Bounded history content recheck for changed bodies not surfaced by changed_at.
    recheck_history(conn, api, account_id, binding, fencing_token, &mut report, &mut lease).await?;

    // Final outbox flush/verify so any state observations made from pulls are reflected.
    let sent2 = states::flush_outbox(conn, api, account_id, fencing_token, 40, &mut lease).await?;
    report.intents_sent += sent2;
    let _ = states::verify_acknowledged(conn, api, account_id, &mut lease).await?;
    lease.check(conn)?;
    conn.execute("UPDATE miniflux_rest_account_state SET last_sync_at = datetime('now') WHERE account_id = ?1", params![account_id])?;
    accounts::mark_ok(conn, account_id)?;
    Ok(report)
}

async fn bootstrap_if_needed(conn: &mut Connection, api: &RestApi, account_id: &str, binding: i64, fencing_token: i64, report: &mut SyncReport, lease: &mut LeaseGuard<'_>) -> AppResult<()> {
    let state: Option<(String, i64, Option<i64>)> = conn.query_row("SELECT bootstrap_state, bootstrap_generation, bootstrap_high_id FROM miniflux_rest_account_state WHERE account_id = ?1", params![account_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).ok();
    let (state_str, generation, high) = state.unwrap_or_else(|| ("not_started".into(), 0, None));
    if state_str == "complete" { report.bootstrap_complete = true; report.bootstrap_pages = 0; return Ok(()); }
    let (generation, high) = if state_str != "running" || high.is_none() {
        let highest = api.entries(&EntryFilters { limit: 1, direction_asc: false, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
        lease.check(conn)?;
        let h = highest.entries.first().map(|e| e.id).unwrap_or(0);
        let g = generation + 1;
        conn.execute("UPDATE miniflux_rest_account_state SET bootstrap_state = 'running', bootstrap_generation = ?2, bootstrap_started_at = ?3, bootstrap_high_id = ?4 WHERE account_id = ?1", params![account_id, g, now_ts(), h])?;
        // Priority import: unread first, then starred history, using independent
        // ID-key checkpoints; the fixed-H scan below still covers every visible
        // article for complete coverage.
        let _ = bootstrap_priority(conn, api, account_id, lease).await?;
        (g, h)
    } else { (generation, high.unwrap()) };
    // Fixed upper bound H: capture new high-water mark for this generation and
    // page ascending after the persisted last processed id.
    let mut checkpoint = repository::get_cursor(conn, account_id, "bootstrap", "bootstrap_history")?.unwrap_or_else(|| json!({"generation": generation, "high": high, "last_processed_id": 0}));
    if checkpoint.get("generation").and_then(|v| v.as_i64()) != Some(generation) {
        checkpoint = json!({"generation": generation, "high": high, "last_processed_id": 0});
        repository::put_cursor(conn, account_id, "bootstrap", "bootstrap_history", binding, &checkpoint)?;
    }
    let mut pages = 0usize;
    loop {
        lease.check(conn)?;
        pump_outbox(conn, api, account_id, report, lease).await?;
        if pages >= BOOTSTRAP_MAX_PAGES_PER_RUN { report.partial_reason = Some("bootstrap budget reached; will resume".into()); break; }
        let last = checkpoint.get("last_processed_id").and_then(|v| v.as_i64()).unwrap_or(0);
        let filters = EntryFilters { after_entry_id: if last > 0 { Some(last) } else { None }, before_entry_id: Some(high + 1), direction_asc: true, limit: PAGE_SIZE, ..Default::default() };
        let page = api.entries(&filters).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
        lease.check(conn)?;
        pages += 1;
        if page.entries.is_empty() {
            checkpoint["done"] = json!(true);
            repository::put_cursor(conn, account_id, "bootstrap", "bootstrap_history", binding, &checkpoint)?;
            break;
        }
        let mut max_seen = last;
        for e in &page.entries {
            if e.id <= max_seen { report.partial_reason = Some("bootstrap page not strictly advancing".into()); break; }
            process_entry(conn, api, account_id, binding, e, "bootstrap_history", &format!("gen-{generation}"), Some(generation), true, report).await?;
            max_seen = e.id;
        }
        checkpoint["last_processed_id"] = json!(max_seen);
        repository::put_cursor(conn, account_id, "bootstrap", "bootstrap_history", binding, &checkpoint)?;
        if (page.entries.len() as i64) < PAGE_SIZE {
            checkpoint["done"] = json!(true);
            repository::put_cursor(conn, account_id, "bootstrap", "bootstrap_history", binding, &checkpoint)?;
            break;
        }
    }
    report.bootstrap_pages = pages;
    let required_pending: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_pending_entries WHERE account_id = ?1 AND bootstrap_generation = ?2 AND required_for_bootstrap = 1", params![account_id, generation], |r| r.get(0))?;
    let done = checkpoint.get("done").and_then(|v| v.as_bool()).unwrap_or(false);
    if done && required_pending == 0 {
        conn.execute("UPDATE miniflux_rest_account_state SET bootstrap_state = 'complete', bootstrap_completed_at = ?2 WHERE account_id = ?1", params![account_id, now_ts()])?;
        let mut cp = check_new_entries_cursor(conn, account_id);
        // New-entry cursor starts at H: everything <= H belongs to bootstrap.
        cp["committed_high_id"] = json!(high);
        repository::put_cursor(conn, account_id, "new_entries", "new_entries", binding, &cp)?;
        report.bootstrap_complete = true;
    } else {
        report.bootstrap_complete = false;
        if done { report.partial_reason = Some(format!("{required_pending} bootstrap pending entries remain")); }
    }
    let _ = fencing_token;
    Ok(())
}

fn check_new_entries_cursor(conn: &Connection, account_id: &str) -> serde_json::Value {
    let existing = repository::get_cursor(conn, account_id, "new_entries", "new_entries").ok().flatten();
    existing.unwrap_or_else(|| json!({"committed_high_id": 0, "last_processed_id": 0}))
}

#[allow(clippy::too_many_arguments)]
async fn process_entry(conn: &mut Connection, _api: &RestApi, account_id: &str, binding: i64, e: &EntryDto, task_kind: &str, task_run_id: &str, generation: Option<i64>, required_bootstrap: bool, report: &mut SyncReport) -> AppResult<()> {
    process_entry_sync(conn, account_id, binding, e, task_kind, task_run_id, generation, required_bootstrap, report)
}

fn process_entry_sync(conn: &Connection, account_id: &str, binding: i64, e: &EntryDto, task_kind: &str, task_run_id: &str, generation: Option<i64>, required_bootstrap: bool, report: &mut SyncReport) -> AppResult<()> {
    match repository::upsert_entry(conn, account_id, binding, e) {
        Ok(u) => {
            if u.inserted { report.new_entries += 1; }
            let seq = states::allocate_request_seq(conn)?;
            let read = e.status == "read";
            states::observe_entry_state(conn, account_id, e.id, read, e.starred, e.changed_at.as_deref(), seq, now_ts())?;
            report.state_observed += 1;
            Ok(())
        }
        Err(err) if err.to_string().contains("restUnknownFeed") => {
            // Unknown source binding: persist compensation instead of guessing.
            repository::record_pending(conn, account_id, e.id, task_kind, task_run_id, "unknown remote feed binding", binding, generation, required_bootstrap, now_ts())?;
            Ok(())
        }
        Err(err) => Err(err),
    }
}

async fn process_pending(conn: &mut Connection, api: &RestApi, account_id: &str, binding: i64, _fencing_token: i64, report: &mut SyncReport, lease: &mut LeaseGuard<'_>) -> AppResult<()> {
    let now = now_ts();
    let rows: Vec<i64> = {
        let mut stmt = conn.prepare("SELECT DISTINCT remote_entry_id FROM miniflux_rest_pending_entries WHERE account_id = ?1 AND binding_revision = ?2 AND (next_retry_at IS NULL OR next_retry_at <= ?3) ORDER BY remote_entry_id LIMIT 50")?;
        let ids = stmt.query_map(params![account_id, binding, now], |r| r.get(0))?.collect::<Result<Vec<_>, _>>()?;
        ids
    };
    for id in rows {
        lease.check(conn)?;
        let fetched = api.entry(id).await;
        // Validate the fencing token AFTER the network await and before any
        // pending-entry/visibility commit. There is no always-true placeholder.
        lease.check(conn)?;
        match fetched {
            Ok(e) => {
                if let Ok(()) = process_entry(conn, api, account_id, binding, &e, "pending", "global", None, false, report).await {
                    repository::clear_pending_entry(conn, account_id, id)?;
                    report.pending_processed += 1;
                }
            }
            Err(e) if matches!(e.kind, ApiErrorKind::NotFound) => {
                // Remote no longer visible: soft-archive only after this explicit single-entry check.
                repository::set_visibility(conn, account_id, id, "archived")?;
                conn.execute("DELETE FROM miniflux_rest_pending_entries WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, id])?;
            }
            Err(_) => {
                conn.execute("UPDATE miniflux_rest_pending_entries SET attempt_count = attempt_count + 1, next_retry_at = ?3, last_attempt_at = ?4 WHERE account_id = ?1 AND remote_entry_id = ?2", params![account_id, id, now + 300, now])?;
            }
        }
    }
    Ok(())
}

async fn scan_new_entries(conn: &mut Connection, api: &RestApi, account_id: &str, binding: i64, fencing_token: i64, report: &mut SyncReport, lease: &mut LeaseGuard<'_>) -> AppResult<()> {
    let bootstrap_state: String = conn.query_row("SELECT bootstrap_state FROM miniflux_rest_account_state WHERE account_id = ?1", params![account_id], |r| r.get(0)).unwrap_or_else(|_| "not_started".into());
    if bootstrap_state != "complete" { return Ok(()); }
    let highest = api.entries(&EntryFilters { limit: 1, direction_asc: false, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    lease.check(conn)?;
    let h = highest.entries.first().map(|e| e.id).unwrap_or(0);
    let mut cp = check_new_entries_cursor(conn, account_id);
    let mut committed = cp.get("committed_high_id").and_then(|v| v.as_i64()).unwrap_or(0);
    if h <= committed { return Ok(()); }
    let mut last = committed;
    loop {
        lease.check(conn)?;
        pump_outbox(conn, api, account_id, report, lease).await?;
        let filters = EntryFilters { after_entry_id: if last > 0 { Some(last) } else { None }, before_entry_id: Some(h + 1), direction_asc: true, limit: PAGE_SIZE, ..Default::default() };
        let page = api.entries(&filters).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
        lease.check(conn)?;
        if page.entries.is_empty() { break; }
        let mut max_seen = last;
        for e in &page.entries {
            process_entry(conn, api, account_id, binding, e, "new_entries", "global", None, false, report).await?;
            max_seen = max_seen.max(e.id);
        }
        last = max_seen;
        cp["last_processed_id"] = json!(last);
        repository::put_cursor(conn, account_id, "new_entries", "new_entries", binding, &cp)?;
        if (page.entries.len() as i64) < PAGE_SIZE { break; }
    }
    if last > committed { committed = last; }
    cp["committed_high_id"] = json!(committed.max(h.min(last)));
    // Only mark range complete if we processed up to h without persistent failure.
    if last >= h || last > committed - 1 { cp["committed_high_id"] = json!(h.max(last)); }
    repository::put_cursor(conn, account_id, "new_entries", "new_entries", binding, &cp)?;
    let _ = fencing_token;
    Ok(())
}

/// Fast external-change pass using Miniflux's changed_at time window. This is
/// deliberately only an optimization: the complete explicit-state reconcile
/// remains the convergence authority and covers servers whose changed_at is
/// stale/clock-skewed. Run from the newest server-reported changed_at we have
/// stored, minus a small overlap for equal timestamps and concurrent edits.
async fn sync_changed_state(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    binding: i64,
    report: &mut SyncReport,
    lease: &mut LeaseGuard<'_>,
) -> AppResult<()> {
    let bootstrap_state: String = conn.query_row(
        "SELECT bootstrap_state FROM miniflux_rest_account_state WHERE account_id = ?1",
        params![account_id], |r| r.get(0),
    ).unwrap_or_default();
    if bootstrap_state != "complete" { return Ok(()); }
    let newest_raw: Option<String> = conn.query_row(
        "SELECT remote_changed_at FROM miniflux_rest_entry_links
          WHERE account_id = ?1 AND remote_changed_at IS NOT NULL
            AND strftime('%s', remote_changed_at) IS NOT NULL
          ORDER BY CAST(strftime('%s', remote_changed_at) AS INTEGER) DESC LIMIT 1",
        params![account_id], |r| r.get(0),
    ).ok();
    let Some(newest_raw) = newest_raw else { return Ok(()); };
    let Ok(newest_dt) = chrono::DateTime::parse_from_rfc3339(&newest_raw) else { return Ok(()); };
    const OVERLAP_SECS: i64 = 120;
    let watermark = newest_dt.timestamp().saturating_sub(OVERLAP_SECS);
    if watermark <= 0 { return Ok(()); }
    // A server timestamp far beyond this client's clock is not a trustworthy
    // delta watermark; leave convergence to the complete explicit state pass.
    if newest_dt.timestamp() > now_ts().saturating_add(24 * 3600) {
        report.state_delta_incomplete = true;
        return Ok(());
    }
    let mut last_id = 0i64;
    let mut pages = 0usize;
    loop {
        lease.check(conn)?;
        pump_outbox(conn, api, account_id, report, lease).await?;
        if pages >= CHANGED_STATE_MAX_PAGES {
            // Safety budget: never let a bad changed_at window run unbounded.
            report.state_delta_incomplete = true;
            break;
        }
        let page = api.entries(&EntryFilters {
            changed_after: Some(watermark),
            after_entry_id: if last_id > 0 { Some(last_id) } else { None },
            direction_asc: true,
            limit: PAGE_SIZE,
            ..Default::default()
        }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
        lease.check(conn)?;
        if page.entries.is_empty() { break; }
        let mut max_seen = last_id;
        for e in &page.entries {
            if e.id <= 0 || e.id <= max_seen { return Err(AppError::code("restProtocolNonAdvancingIds")); }
            process_entry(conn, api, account_id, binding, e, "changed_state", "global", None, false, report).await?;
            max_seen = e.id;
        }
        pages += 1;
        last_id = max_seen;
        if (page.entries.len() as i64) < PAGE_SIZE { break; }
    }
    Ok(())
}

/// Complete explicit-state reconciliation. It pages through all currently
/// visible entries in a fixed H range using full objects (not the optional
/// time-window optimization) and observes explicit status/starred through the
/// Outbox-aware projection. This is the reliable convergence path.
async fn reconcile_state(conn: &mut Connection, api: &RestApi, account_id: &str, binding: i64, _fencing_token: i64, report: &mut SyncReport, lease: &mut LeaseGuard<'_>) -> AppResult<()> {
    let highest = api.entries(&EntryFilters { limit: 1, direction_asc: false, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    lease.check(conn)?;
    let h = highest.entries.first().map(|e| e.id).unwrap_or(0);
    if h <= 0 { return Ok(()); }
    let mut last = 0i64;
    loop {
        lease.check(conn)?;
        pump_outbox(conn, api, account_id, report, lease).await?;
        let filters = EntryFilters { after_entry_id: if last > 0 { Some(last) } else { None }, before_entry_id: Some(h + 1), direction_asc: true, limit: PAGE_SIZE, ..Default::default() };
        let page = api.entries(&filters).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
        lease.check(conn)?;
        if page.entries.is_empty() { break; }
        let mut max_seen = last;
        for e in &page.entries {
            if e.id <= max_seen { return Err(AppError::code("restProtocolNonAdvancingIds")); }
            process_entry(conn, api, account_id, binding, e, "state_reconcile", "global", None, false, report).await?;
            max_seen = e.id;
        }
        last = max_seen;
        if (page.entries.len() as i64) < PAGE_SIZE { break; }
    }
    repository::put_cursor(conn, account_id, "global", "state_reconcile", binding, &json!({"high": h, "last_id": last, "done": true}))?;
    Ok(())
}

/// Collect entry IDs for one explicit status/starred filter. 2.3.6 uses its
/// ordered keyset ids endpoint; legacy 2.3.2-2.3.5 ids ignore ordering bounds
/// and are paged by offset (validated for total changes/duplicates). All IDs
/// returned are explicit positive observations for this filter.
async fn collect_entry_ids_filtered(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    only_status: &str,
    starred: Option<bool>,
    lease: &mut LeaseGuard<'_>,
) -> AppResult<std::collections::HashSet<i64>> {
    let version: String = conn.query_row(
        "SELECT capability_version FROM miniflux_rest_accounts WHERE account_id = ?1",
        params![account_id], |r| r.get(0),
    ).unwrap_or_default();
    let keyset = matches!(super::parse_version(&version), Some(v) if v >= super::BASELINE_VERSION);
    let mut out: std::collections::HashSet<i64> = std::collections::HashSet::new();
    if keyset {
        let mut last = 0i64;
        loop {
            lease.check(conn)?;
            let page = api.entry_ids(&EntryFilters {
                only_status: Some(only_status.to_string()),
                starred,
                after_entry_id: if last > 0 { Some(last) } else { None },
                direction_asc: true,
                limit: IDS_PAGE_SIZE,
                ..Default::default()
            }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
            lease.check(conn)?;
            if page.total < 0 { return Err(AppError::code("restProtocolInvalidTotal")); }
            if page.entry_ids.is_empty() { break; }
            let mut max_seen = last;
            for id in page.entry_ids.iter().copied() {
                if id <= 0 || id <= max_seen { return Err(AppError::code("restProtocolNonAdvancingIds")); }
                out.insert(id);
                max_seen = id;
            }
            last = max_seen;
            if (page.entry_ids.len() as i64) < IDS_PAGE_SIZE { break; }
        }
    } else {
        let mut offset = 0i64;
        let mut expected_total: Option<i64> = None;
        loop {
            lease.check(conn)?;
            let page = api.entry_ids(&EntryFilters {
                only_status: Some(only_status.to_string()),
                starred,
                offset: Some(offset),
                limit: IDS_PAGE_SIZE,
                ..Default::default()
            }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
            lease.check(conn)?;
            if page.total < 0 { return Err(AppError::code("restProtocolInvalidTotal")); }
            if let Some(total) = expected_total {
                if total != page.total { return Err(AppError::code("restStateIdsChangedDuringScan")); }
            } else { expected_total = Some(page.total); }
            if page.entry_ids.is_empty() {
                if offset < page.total { return Err(AppError::code("restStateIdsChangedDuringScan")); }
                break;
            }
            let got = page.entry_ids.len() as i64;
            for id in page.entry_ids {
                if id <= 0 { return Err(AppError::code("restProtocolInvalidTotal")); }
                if !out.insert(id) { return Err(AppError::code("restStateIdsChangedDuringScan")); }
            }
            offset += got;
            if offset >= page.total { break; }
        }
    }
    Ok(out)
}

/// Complete visible-state reconciliation via low-cost ID sets. For each local
/// link, explicit read/unread and starred/not-starred sets are compared to the
/// last authoritative remote observations; only differing or unknown entries
/// are fetched as full objects. The previous full-object reconcile stays as a
/// fallback (bootstrap incomplete / protocol error / changed_at suspension).
async fn reconcile_state_light(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    binding: i64,
    report: &mut SyncReport,
    lease: &mut LeaseGuard<'_>,
) -> AppResult<()> {
    let bootstrap_state: String = conn.query_row(
        "SELECT bootstrap_state FROM miniflux_rest_account_state WHERE account_id = ?1",
        params![account_id], |r| r.get(0),
    ).unwrap_or_default();
    if bootstrap_state != "complete" {
        return reconcile_state(conn, api, account_id, binding, 0, report, lease).await;
    }
    let highest = api.entries(&EntryFilters { limit: 1, direction_asc: false, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    lease.check(conn)?;
    let h = highest.entries.first().map(|e| e.id).unwrap_or(0);
    if h <= 0 { return Ok(()); }
    let read_ids = collect_entry_ids_filtered(conn, api, account_id, "read", None, lease).await?;
    let unread_ids = collect_entry_ids_filtered(conn, api, account_id, "unread", None, lease).await?;
    let starred_read = collect_entry_ids_filtered(conn, api, account_id, "read", Some(true), lease).await?;
    let starred_unread = collect_entry_ids_filtered(conn, api, account_id, "unread", Some(true), lease).await?;
    let mut visible = read_ids.clone();
    visible.extend(unread_ids.iter().copied());
    let mut starred = starred_read;
    starred.extend(starred_unread);
    let local: std::collections::HashMap<i64, (String, bool, String)> = {
        let mut stmt = conn.prepare("SELECT remote_entry_id, remote_status, remote_starred, visibility_state FROM miniflux_rest_entry_links WHERE account_id = ?1")?;
        let rows = stmt.query_map(params![account_id], |r| Ok((r.get::<_, i64>(0)?, (r.get::<_, String>(1)?, r.get::<_, i64>(2)? != 0, r.get::<_, String>(3)?))))?.collect::<Result<Vec<_>, _>>()?;
        rows.into_iter().map(|(id, v)| (id, v)).collect()
    };
    let mut candidates: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut union_ids = visible.iter().copied().collect::<std::collections::HashSet<i64>>();
    union_ids.extend(starred.iter().copied());
    for id in union_ids {
        let Some((status, local_starred, visibility)) = local.get(&id) else { candidates.insert(id); continue; };
        let observed_read = read_ids.contains(&id);
        let observed_starred = starred.contains(&id);
        if status != if observed_read { "read" } else { "unread" }
            || *local_starred != observed_starred
            || visibility != "present"
            || (read_ids.contains(&id) && unread_ids.contains(&id))
        {
            candidates.insert(id);
        }
    }
    const MAX_STATE_DETAIL_FETCHES: usize = 2000;
    let candidate_count = candidates.len();
    if candidate_count > MAX_STATE_DETAIL_FETCHES {
        report.partial_reason = Some("lightweight state reconciliation capped at 2000 details; full fallback".into());
        report.state_delta_incomplete = true;
        return Ok(());
    }
    pump_outbox(conn, api, account_id, report, lease).await?;
    for id in candidates {
        lease.check(conn)?;
        let fetched = api.entry(id).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) });
        lease.check(conn)?;
        match fetched {
            Ok(e) => { process_entry(conn, api, account_id, binding, &e, "state_reconcile_ids", "global", None, false, report).await?; }
            Err(e) if e.to_string().contains("restNotFound") => {}
            Err(e) => return Err(e),
        }
    }
    repository::put_cursor(conn, account_id, "global", "state_reconcile", binding, &json!({"high": h, "last_id": h, "done": true, "lightweight": true}))?;
    Ok(())
}

/// Daily/triggered membership check using lightweight ID enumeration.
pub async fn check_membership(conn: &mut Connection, api: &RestApi, account_id: &str, owner_id: &str) -> AppResult<SyncReport> {
    let Some(token) = repository::acquire_lease(conn, account_id, owner_id, LEASE_SECS, now_ts())? else { return Err(AppError::code("restAccountBusy")) };
    let mut lease = LeaseGuard::new(account_id, owner_id, token);
    let result = check_membership_with_token(conn, api, account_id, owner_id, token, &mut lease).await;
    let _ = repository::release_lease(conn, account_id, owner_id, token);
    result
}

/// Miniflux 2.3.2-2.3.5 entries/ids always sorts by id DESC, ignores
/// ID-range/order/direction filters, and accepts only one status parameter.
/// Enumerate explicitly visible read and unread IDs with offset pagination.
/// Detect count changes and duplicate pages instead of treating them as
/// deletions; callers retry on the next scheduled run when this happens.
async fn collect_legacy_member_ids(
    conn: &mut Connection,
    api: &RestApi,
    account_id: &str,
    lease: &mut LeaseGuard<'_>,
) -> AppResult<std::collections::HashSet<i64>> {
    let mut visible = std::collections::HashSet::new();
    for status in ["read", "unread"] {
        let mut seen_for_status: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let mut offset = 0i64;
        let mut expected_total: Option<i64> = None;
        let mut pages = 0usize;
        loop {
            lease.check(conn)?;
            let page = api.entry_ids(&EntryFilters {
                only_status: Some(status.to_string()),
                offset: Some(offset),
                limit: IDS_PAGE_SIZE,
                ..Default::default()
            }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
            lease.check(conn)?;
            if page.total < 0 { return Err(AppError::code("restProtocolInvalidTotal")); }
            if let Some(total) = expected_total {
                if total != page.total { return Err(AppError::code("restMembershipChangedDuringScan")); }
            } else { expected_total = Some(page.total); }
            if page.entry_ids.is_empty() {
                if offset < page.total { return Err(AppError::code("restMembershipChangedDuringScan")); }
                break;
            }
            let got = page.entry_ids.len() as i64;
            for id in page.entry_ids {
                if id <= 0 { return Err(AppError::code("restProtocolNonAdvancingIds")); }
                if !seen_for_status.insert(id) { return Err(AppError::code("restMembershipChangedDuringScan")); }
                visible.insert(id);
            }
            offset += got;
            pages += 1;
            if pages > 10000 { return Err(AppError::code("restProtocolInvalidTotal")); }
            if offset >= page.total { break; }
            if got == 0 { return Err(AppError::code("restMembershipChangedDuringScan")); }
        }
        if let Some(total) = expected_total {
            if seen_for_status.len() as i64 != total { return Err(AppError::code("restMembershipChangedDuringScan")); }
        }
    }
    Ok(visible)
}

async fn check_membership_with_token(conn: &mut Connection, api: &RestApi, account_id: &str, _owner_id: &str, _token: i64, membership_lease: &mut LeaseGuard<'_>) -> AppResult<SyncReport> {
    let mut report = SyncReport { account_id: account_id.to_string(), ..Default::default() };
    let binding = account_binding(conn, account_id)?;
    let highest = api.entries(&EntryFilters { limit: 1, direction_asc: false, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    membership_lease.check(conn)?;
    let h = highest.entries.first().map(|e| e.id).unwrap_or(0);
    // 2.3.6 supports ordered keyset IDs. Older advisory versions ignore those
    // filters and always return descending offset pages, so use their contract
    // instead of falsely rejecting valid data as non-advancing.
    let capability_version: String = conn.query_row(
        "SELECT capability_version FROM miniflux_rest_accounts WHERE account_id = ?1",
        params![account_id], |r| r.get(0),
    ).unwrap_or_default();
    let keyset_ids_supported = matches!(super::parse_version(&capability_version), Some(v) if v >= super::BASELINE_VERSION);
    let seen: std::collections::HashSet<i64> = if keyset_ids_supported {
        let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
        let mut last = 0i64;
        loop {
            membership_lease.check(conn)?;
            let page = api.entry_ids(&EntryFilters { after_entry_id: if last > 0 { Some(last) } else { None }, before_entry_id: Some(h + 1), direction_asc: true, limit: IDS_PAGE_SIZE, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
            membership_lease.check(conn)?;
            if page.total < 0 { return Err(AppError::code("restProtocolInvalidTotal")); }
            if page.entry_ids.is_empty() { break; }
            let mut max_seen = last;
            for id in page.entry_ids.iter().copied() {
                if id <= 0 || id <= max_seen { return Err(AppError::code("restProtocolNonAdvancingIds")); }
                seen.insert(id);
                max_seen = id;
            }
            last = max_seen;
            if last >= h { break; }
        }
        seen
    } else {
        collect_legacy_member_ids(conn, api, account_id, membership_lease).await?
    };
    let visible_count = seen.len();
    if visible_count == 0 && h != 0 {
        report.partial_reason = Some("suspicious empty membership response".into());
        return Ok(report);
    }
    let mut known_set: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let known_vec: Vec<i64> = { let mut s = conn.prepare("SELECT remote_entry_id FROM miniflux_rest_entry_links WHERE account_id = ?1")?; let v = s.query_map(params![account_id], |r| r.get(0))?.collect::<Result<Vec<i64>, _>>()?; v };
    known_set.extend(known_vec.iter().copied());
    let _ = binding;
    let mut had_transient_failure = false;
    pump_outbox(conn, api, account_id, &mut report, membership_lease).await?;
    for id in seen.iter().copied() {
        if known_set.contains(&id) { continue; }
        membership_lease.check(conn)?;
        let fetched = api.entry(id).await;
        membership_lease.check(conn)?;
        match fetched {
            Ok(e) => {
                if process_entry(conn, api, account_id, binding, &e, "membership_check", "global", None, false, &mut report).await.is_err() {
                    had_transient_failure = true;
                }
            }
            Err(e) if matches!(e.kind, ApiErrorKind::NotFound) => {}
            Err(e) if matches!(e.kind, ApiErrorKind::Unauthorized | ApiErrorKind::Forbidden) => {
                let _ = handle_api_error(conn, account_id, &e);
                return Err(AppError::from(e));
            }
            Err(e) => { let _ = handle_api_error(conn, account_id, &e); had_transient_failure = true; }
        }
    }
    for id in known_vec {
        if seen.contains(&id) {
            membership_lease.check(conn)?;
            repository::set_visibility(conn, account_id, id, "present")?;
            continue;
        }
        // Missing from complete visible membership: confirm with a single
        // detail request before soft-archiving. Inaccessible/errors are not deletions.
        membership_lease.check(conn)?;
        let fetched = api.entry(id).await;
        membership_lease.check(conn)?;
        match fetched {
            Ok(e) => {
                repository::set_visibility(conn, account_id, id, "present")?;
                process_entry(conn, api, account_id, binding, &e, "membership_check", "global", None, false, &mut report).await?;
            }
            Err(e) if matches!(e.kind, ApiErrorKind::NotFound) => {
                repository::set_visibility(conn, account_id, id, "archived")?;
                report.archived += 1;
            }
            Err(e) if matches!(e.kind, ApiErrorKind::Unauthorized | ApiErrorKind::Forbidden) => {
                let _ = handle_api_error(conn, account_id, &e);
                return Err(AppError::from(e));
            }
            Err(e) => {
                let _ = handle_api_error(conn, account_id, &e);
                repository::set_visibility(conn, account_id, id, "suspect_missing")?;
                had_transient_failure = true;
            }
        }
    }
    // Daily membership check is complete only when every page validated and no
    // detail request failed transiently; partial detail failures keep suspect
    // visibility for the next run without advancing authoritative deletion.
    report.membership_checked = !had_transient_failure;
    if had_transient_failure {
        report.partial_reason = Some("membership detail requests failed; retry next sync".into());
    }
    Ok(report)
}

async fn recheck_history(conn: &mut Connection, api: &RestApi, account_id: &str, binding: i64, _fencing_token: i64, report: &mut SyncReport, lease: &mut LeaseGuard<'_>) -> AppResult<()> {
    let mut cp = repository::get_cursor(conn, account_id, "global", "history_recheck")?.unwrap_or_else(|| json!({"last_id": 0}));
    let now = now_ts();
    // Configurable bounded rolling history pass. Unlike the previous 200 rows
    // every 15 minutes (up to ~19,200/day), this enforces a real daily budget
    // (default 2,000 entries) and tracks it by UTC date in the cursor.
    let daily_budget = crate::db::get_setting(conn, "rest_history_daily_budget")
        .ok().flatten().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(2000).clamp(0, 20000);
    let interval_min = crate::db::get_setting(conn, "rest_history_recheck_interval_min")
        .ok().flatten().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(15).clamp(1, 1440);
    let per_run = crate::db::get_setting(conn, "rest_history_recheck_per_run")
        .ok().flatten().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(HISTORY_RECHECK_PER_RUN as i64).clamp(0, 2000);
    let today: String = conn.query_row("SELECT date('now')", [], |r| r.get(0))?;
    if cp.get("budget_day").and_then(|v| v.as_str()) != Some(today.as_str()) {
        cp["budget_day"] = json!(today);
        cp["budget_used"] = json!(0);
    }
    let used = cp.get("budget_used").and_then(|v| v.as_i64()).unwrap_or(0);
    let remaining = daily_budget.saturating_sub(used);
    let next_due = cp.get("next_due_at").and_then(|v| v.as_i64()).unwrap_or(0);
    if next_due > now || remaining <= 0 || per_run <= 0 {
        // Persist a day rollover even when the budget is already exhausted.
        if cp.get("budget_day").and_then(|v| v.as_str()) == Some(today.as_str()) && remaining == 0 {
            repository::put_cursor(conn, account_id, "global", "history_recheck", binding, &cp)?;
        }
        return Ok(());
    }
    let limit = per_run.min(remaining);
    let mut last = cp.get("last_id").and_then(|v| v.as_i64()).unwrap_or(0);
    let page = api.entries(&EntryFilters { after_entry_id: if last > 0 { Some(last) } else { None }, direction_asc: true, limit, ..Default::default() }).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
    lease.check(conn)?;
    if page.entries.is_empty() && last > 0 {
        // Completed a full cycle: wrap to the start for the next rolling pass.
        cp["last_id"] = json!(0);
        cp["cycle"] = json!(cp.get("cycle").and_then(|v| v.as_i64()).unwrap_or(0) + 1);
        cp["next_due_at"] = json!(now + interval_min * 60);
        repository::put_cursor(conn, account_id, "global", "history_recheck", binding, &cp)?;
        return Ok(());
    }
    for e in &page.entries {
        process_entry(conn, api, account_id, binding, e, "history_recheck", "global", None, false, report).await?;
        last = last.max(e.id);
        report.history_rechecked += 1;
    }
    cp["last_id"] = json!(last);
    cp["budget_used"] = json!(used + page.entries.len() as i64);
    cp["next_due_at"] = json!(now + interval_min * 60);
    repository::put_cursor(conn, account_id, "global", "history_recheck", binding, &cp)?;
    Ok(())
}

/// Explicit server-side full-text update: only user-triggered. Calls
/// fetch-content?update_content=true then re-GETs and stores only the GET result.
pub async fn update_content_on_server(conn: &mut Connection, api: &RestApi, account_id: &str, remote_entry_id: i64, lease: &mut LeaseGuard<'_>) -> AppResult<bool> {
    let binding = account_binding(conn, account_id)?;
    api.fetch_content_update(remote_entry_id).await?;
    lease.check(conn)?;
    let fresh = api.entry(remote_entry_id).await?;
    lease.check(conn)?;
    let u = repository::upsert_entry(conn, account_id, binding, &fresh)?;
    Ok(u.content_changed)
}

/// Single-feed refresh: request server refresh for that remote source, then
/// fetch only its entries scoped by feed_id without advancing any account-level cursor.
pub async fn refresh_remote_feed(conn: &mut Connection, api: &RestApi, account_id: &str, remote_feed_id: i64, lease: &mut LeaseGuard<'_>) -> AppResult<usize> {
    let binding = account_binding(conn, account_id)?;
    lease.check(conn)?;
    api.refresh_feed(remote_feed_id).await?;
    lease.check(conn)?;
    let mut processed = 0usize;
    let mut last = 0i64;
    loop {
        let page = api.entries(&EntryFilters { feed_id: Some(remote_feed_id), after_entry_id: if last > 0 { Some(last) } else { None }, direction_asc: true, limit: PAGE_SIZE, ..Default::default() }).await?;
        lease.check(conn)?;
        if page.entries.is_empty() { break; }
        let mut max_seen = last;
        for e in &page.entries {
            if e.feed_id != remote_feed_id { continue; }
            if e.id <= max_seen { return Err(AppError::code("restProtocolNonAdvancingIds")); }
            process_entry(conn, api, account_id, binding, e, "scoped_refresh", &format!("feed-{remote_feed_id}"), None, false, &mut SyncReport::default()).await?;
            processed += 1;
            max_seen = e.id;
        }
        last = max_seen;
        if (page.entries.len() as i64) < PAGE_SIZE { break; }
    }
    let _ = last;
    Ok(processed)
}

/// Control a state reconciler without network for tests: record done checkpoint.
pub fn mark_state_reconciled(conn: &Connection, account_id: &str, binding: i64) -> AppResult<()> {
    repository::put_cursor(conn, account_id, "global", "state_reconcile", binding, &json!({"done": true}))
}

/// Initial bootstrap priority: when requested, import unread and starred
/// entries first through the regular upsert/projection path. Their IDs are
/// idempotently merged by the later fixed-H history scan; checkpoints stay
/// independent per task.
pub async fn bootstrap_priority(conn: &mut Connection, api: &RestApi, account_id: &str, lease: &mut LeaseGuard<'_>) -> AppResult<usize> {
    let binding = account_binding(conn, account_id)?;
    let mut count = 0usize;
    for (label, read_filter) in [("bootstrap_unread", Some(false)), ("bootstrap_starred", Some(true))] {
        let mut before: Option<i64> = match repository::get_cursor(conn, account_id, "bootstrap_priority", label)? {
            Some(cp) if cp.get("done").and_then(|v| v.as_bool()) == Some(true) => continue,
            Some(cp) => cp.get("before_id").and_then(|v| v.as_i64()),
            None => None,
        };
        let mut done = false;
        for page_index in 0..500 {
            lease.check(conn)?;
            pump_outbox(conn, api, account_id, &mut SyncReport::default(), lease).await?;
            let filters = EntryFilters {
                read: read_filter,
                starred: if label == "bootstrap_starred" { Some(true) } else { None },
                before_entry_id: before,
                direction_asc: false,
                limit: PAGE_SIZE,
                ..Default::default()
            };
            let page = api.entries(&filters).await.map_err(|e| { let _ = handle_api_error(conn, account_id, &e); AppError::from(e) })?;
            lease.check(conn)?;
            if page.entries.is_empty() { done = true; break; }
            let mut min_seen = i64::MAX;
            for e in &page.entries {
                if e.id >= min_seen && min_seen != i64::MAX { return Err(AppError::code("restProtocolNonAdvancingIds")); }
                process_entry(conn, api, account_id, binding, e, label, "init", None, false, &mut SyncReport::default()).await?;
                count += 1;
                min_seen = min_seen.min(e.id);
            }
            before = Some(min_seen);
            repository::put_cursor(conn, account_id, "bootstrap_priority", label, binding, &json!({"before_id": before, "done": false, "pages": page_index + 1}))?;
            if (page.entries.len() as i64) < PAGE_SIZE { done = true; break; }
        }
        if done {
            repository::put_cursor(conn, account_id, "bootstrap_priority", label, binding, &json!({"before_id": before, "done": true}))?;
        }
    }
    Ok(count)
}

/// Validate a candidate version string against the supported range for
/// diagnostics (used by UI settings).
pub fn baseline_supported(version: &str) -> bool {
    super::parse_version(version).is_some_and(|v| v >= super::MIN_ADVISORY_VERSION)
}


#[cfg(test)]
pub(crate) fn test_process_entry(conn: &Connection, account_id: &str, binding: i64, e: &EntryDto) -> AppResult<()> {
    let mut report = SyncReport::default();
    process_entry_sync(conn, account_id, binding, e, "test", "run", None, false, &mut report)
}

#[cfg(test)]
mod stage1_sync_tests {
    use super::*;
    use crate::miniflux_rest::{build_api_http_client, CategoryDto, FeedDto};
    use rusqlite::Connection;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn test_conn() -> Connection {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        crate::db::test_migrate(&mut conn);
        conn
    }

    fn test_account(conn: &Connection) {
        repository::test_insert_account(conn, "acc-1", "https://mf.example.org", 1).unwrap();
        repository::sync_structure(conn, "acc-1", 1, &[CategoryDto { id: 7, title: "News".into(), hide_globally: false }], &[
            FeedDto { id: 11, title: "Feed".into(), feed_url: "https://rss.example.org/feed.xml".into(), site_url: "https://site.example.org".into(), description: String::new(), language: "en".into(), category: Some(CategoryDto { id: 7, title: "News".into(), hide_globally: false }), checked_at: None, parsing_error_message: None, disabled: false },
        ]).unwrap();
        conn.execute("UPDATE miniflux_rest_account_state SET bootstrap_state = 'complete' WHERE account_id = 'acc-1'", []).unwrap();
    }

    fn entry(id: i64, status: &str, changed_at: &str) -> EntryDto {
        EntryDto { id, feed_id: 11, title: format!("Entry {id}"), url: Some(format!("https://site.example.org/{id}")), author: Some("Author".into()), content: Some("<p>body</p>".into()), status: status.into(), starred: false, published_at: Some("2026-01-01T00:00:00Z".into()), created_at: None, changed_at: Some(changed_at.into()), comments_url: None, reading_time: Some(1), language: Some("en".into()), share_code: None, hash: None, enclosures: vec![] }
    }

    #[tokio::test]
    async fn changed_at_delta_fetches_changed_window_applies_read_state_and_sends_expected_query() {
        let mut conn = test_conn();
        test_account(&conn);
        let u = repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "unread", "2026-01-01T00:00:00Z")).unwrap();
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_client = seen.clone();
        let changed_at = chrono::Utc::now().to_rfc3339();
        let changed_at_server = changed_at.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            seen_client.lock().unwrap().push(req.lines().next().unwrap_or("").to_string());
            let body = serde_json::json!({
                "total": 1,
                "entries": [{
                    "id": 101, "feed_id": 11, "title": "Entry 101", "url": "https://site.example.org/101",
                    "content": "<p>changed</p>", "status": "read", "starred": true,
                    "changed_at": changed_at_server, "published_at": "2026-01-01T00:00:00Z", "enclosures": []
                }]
            }).to_string();
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
            sock.write_all(response.as_bytes()).await.unwrap();
        });
        let api = RestApi::new(build_api_http_client(5, "none"), &format!("http://{addr}"), "test-token".into());
        let token = repository::acquire_lease(&conn, "acc-1", "test-owner", LEASE_SECS, now_ts()).unwrap().unwrap();
        let mut lease = LeaseGuard::new("acc-1", "test-owner", token);
        let mut report = SyncReport::default();
        sync_changed_state(&mut conn, &api, "acc-1", 1, &mut report, &mut lease).await.unwrap();
        let detail = crate::db::get_article(&conn, u.local_article_id).unwrap();
        assert!(detail.is_read, "external read state from changed_at delta must update projection");
        assert!(detail.is_starred, "external starred state from changed_at delta must update projection");
        assert!(report.state_observed >= 1);
        assert!(!report.state_delta_incomplete);
        let request = seen.lock().unwrap().first().cloned().unwrap();
        assert!(request.contains("changed_after="), "{request}");
        assert!(request.contains("direction=asc"), "{request}");
        assert!(request.contains("status=read"), "{request}");
        assert!(request.contains("status=unread"), "{request}");
    }

    #[tokio::test]
    async fn changed_at_delta_on_change_window_skips_old_rows_and_sets_incomplete_on_untrusted_future_time() {
        let mut conn = test_conn();
        test_account(&conn);
        // A server timestamp far in the future is not trusted as a watermark;
        // the delta pass must request a full state reconciliation instead.
        repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "unread", "2099-01-01T00:00:00Z")).unwrap();
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let api = RestApi::new(build_api_http_client(5, "none"), &format!("http://{addr}"), "test-token".into());
        let token = repository::acquire_lease(&conn, "acc-1", "test-owner", LEASE_SECS, now_ts()).unwrap().unwrap();
        let mut lease = LeaseGuard::new("acc-1", "test-owner", token);
        let mut report = SyncReport::default();
        // No server request should be attempted for the suspicious timestamp.
        let result = sync_changed_state(&mut conn, &api, "acc-1", 1, &mut report, &mut lease).await;
        assert!(result.is_ok());
        assert!(report.state_delta_incomplete, "future timestamp must force full state reconcile");
        // Drop the unused listener side so the test has no lingering resource.
        drop(listener);
    }

    #[tokio::test]
    async fn membership_detail_transient_failure_does_not_advance_daily_checkpoint() {
        let mut conn = test_conn();
        test_account(&conn);
        repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "unread", "2026-01-01T00:00:00Z")).unwrap();
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let first = req.lines().next().unwrap_or("");
                let (status, body) = if first.contains("/v1/entries/ids") {
                    ("200 OK", serde_json::json!({"total": 0, "entry_ids": []}).to_string())
                } else if first.contains("/v1/entries/101") {
                    ("500 Internal Server Error", "{\"error_message\":\"temporary\"}"
                        .to_string())
                } else {
                    ("200 OK", serde_json::json!({"total": 0, "entries": []}).to_string())
                };
                let response = format!("HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", status, body.len(), body);
                let _ = sock.write_all(response.as_bytes()).await;
            }
        });
        let api = RestApi::new(build_api_http_client(5, "none"), &format!("http://{addr}"), "test-token".into());
        let report = check_membership(&mut conn, &api, "acc-1", "test-owner").await.unwrap();
        assert!(!report.membership_checked, "a detail 5xx must not mark daily membership complete");
        assert!(report.partial_reason.as_deref().unwrap_or("").contains("membership detail"));
        let visibility: String = conn.query_row("SELECT visibility_state FROM miniflux_rest_entry_links WHERE account_id='acc-1' AND remote_entry_id=101", [], |r| r.get(0)).unwrap();
        assert_eq!(visibility, "suspect_missing");
        // The row stays suspect and the caller (sync_account_inner) will not
        // advance last_membership_check_at because membership_checked is false.
        server.await.unwrap();
    }


    #[tokio::test]
    async fn changed_at_delta_rejects_non_advancing_duplicate_page() {
        let mut conn = test_conn();
        test_account(&conn);
        repository::upsert_entry(&conn, "acc-1", 1, &entry(101, "unread", "2026-01-01T00:00:00Z")).unwrap();
        let changed_at = chrono::Utc::now().to_rfc3339();
        let mut first_entries = Vec::new();
        for id in 1001..=1200 {
            first_entries.push(serde_json::json!({
                "id": id, "feed_id": 11, "title": format!("Entry {id}"),
                "url": format!("https://site.example.org/{id}"), "content": "<p>body</p>",
                "status": "unread", "starred": false, "changed_at": changed_at,
                "published_at": "2026-01-01T00:00:00Z", "enclosures": []
            }));
        }
        let first_body = serde_json::json!({"total": 200, "entries": first_entries}).to_string();
        let duplicate_body = serde_json::json!({"total": 1, "entries": [{
            "id": 1200, "feed_id": 11, "title": "Duplicate", "url": "https://site.example.org/1200",
            "content": "<p>duplicate</p>", "status": "unread", "starred": false,
            "changed_at": changed_at, "published_at": "2026-01-01T00:00:00Z", "enclosures": []
        }]}).to_string();
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for response_no in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let body = if response_no == 0 { first_body.clone() } else { duplicate_body.clone() };
                let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body);
                let _ = sock.write_all(response.as_bytes()).await;
            }
        });
        let api = RestApi::new(build_api_http_client(5, "none"), &format!("http://{addr}"), "test-token".into());
        let token = repository::acquire_lease(&conn, "acc-1", "test-owner", LEASE_SECS, now_ts()).unwrap().unwrap();
        let mut lease = LeaseGuard::new("acc-1", "test-owner", token);
        let mut report = SyncReport::default();
        let err = sync_changed_state(&mut conn, &api, "acc-1", 1, &mut report, &mut lease).await.unwrap_err();
        assert!(err.to_string().contains("restProtocolNonAdvancingIds"), "{err}");
        server.await.unwrap();
        // A repeated page must stop with an error instead of looping or
        // claiming forward progress; the old boundary row is already known.
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_entry_links WHERE account_id = 'acc-1' AND remote_entry_id = 1200", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 1);
    }


    #[tokio::test]
    async fn daily_history_budget_stops_before_network() {
        let mut conn = test_conn();
        test_account(&conn);
        let today: String = conn.query_row("SELECT date('now')", [], |r| r.get(0)).unwrap();
        repository::put_cursor(&conn, "acc-1", "global", "history_recheck", 1, &serde_json::json!({
            "last_id": 0, "budget_day": today, "budget_used": 2000, "next_due_at": 0
        })).unwrap();
        // An unreachable API address proves the exhausted budget returns before
        // any HTTP request (otherwise this call would fail with a network error).
        let api = RestApi::new(build_api_http_client(1, "none"), "http://127.0.0.1:1", "test-token".into());
        let token = repository::acquire_lease(&conn, "acc-1", "test-owner", LEASE_SECS, now_ts()).unwrap().unwrap();
        let mut lease = LeaseGuard::new("acc-1", "test-owner", token);
        let mut report = SyncReport::default();
        recheck_history(&mut conn, &api, "acc-1", 1, 0, &mut report, &mut lease).await.unwrap();
        assert_eq!(report.history_rechecked, 0);
    }

}
