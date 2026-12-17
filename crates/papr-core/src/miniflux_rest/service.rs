//! Orchestration helpers used by the desktop app and CLI: account lifecycle
//! (connect/sync/disconnect), state flushing and diagnostics.

use super::accounts::{self, api_client_for, probe_identity, save_verified_account, Capabilities, RestAccount};
use super::repository::now_ts;
use super::states;
use super::sync::{self, SyncReport};
use super::RestApi;
use crate::error::{AppError, AppResult};
use rusqlite::Connection;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct RestStatus {
    pub accounts: Vec<RestAccount>,
    pub active: Option<RestAccount>,
    pub pending_intents: i64,
    pub temporary_cache_entries: usize,
    pub version_supported: bool,
}

pub fn status(conn: &Connection) -> AppResult<RestStatus> {
    let accounts = accounts::list_accounts(conn)?;
    let active = accounts::active_account(conn)?;
    let pending_intents: i64 = conn.query_row("SELECT COUNT(*) FROM miniflux_rest_outbox WHERE delivery_state IN ('pending','sending','acknowledged')", [], |r| r.get(0)).unwrap_or(0);
    Ok(RestStatus { accounts, active, pending_intents, temporary_cache_entries: 0, version_supported: true })
}

/// Connect probes `/v1/me` (no side effects), checks version capability and
/// persists the verified account. Raw token is stored only in the OS store.
pub async fn connect(conn: &mut Connection, base_url: &str, token: &str) -> AppResult<accounts::ConnectOutcome> {
    if token.trim().is_empty() { return Err(AppError::code("restEmptyToken")); }
    let base = super::normalize_base_url(base_url)?;
    let (me, caps) = probe_identity(&base, token.trim()).await?;
    if !caps.supported {
        return Err(AppError::Other(format!("restUnsupportedVersion: {} (need >= 2.3.2 contract status; baseline 2.3.6)", if caps.version.is_empty() { "unknown" } else { &caps.version })));
    }
    let (acc, already_existed) = save_verified_account(conn, &base, token.trim(), &me, &caps)?;
    Ok(accounts::ConnectOutcome { account_id: acc.account_id, base_url: acc.base_url, remote_user_id: acc.remote_user_id, remote_username: acc.remote_username, capabilities: caps, already_existed })
}

pub fn disconnect(conn: &Connection, account_id: &str) -> AppResult<()> {
    accounts::disconnect_account(conn, account_id)
}

/// Run a synchronization pass for an enabled account using the OS-stored
/// token. Never falls back to plaintext or to the legacy GReader provider.
pub async fn run_sync(conn: &mut Connection, http: reqwest::Client, account_id: &str, owner_id: &str) -> AppResult<SyncReport> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else {
        return Err(AppError::code("restAccountNotSendable"));
    };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    sync::sync_account(&mut *conn, &api, account_id, owner_id, "manual").await
}

pub async fn run_membership(conn: &mut Connection, http: reqwest::Client, account_id: &str, owner_id: &str) -> AppResult<SyncReport> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else { return Err(AppError::code("restAccountNotSendable")) };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    sync::check_membership(&mut *conn, &api, account_id, owner_id).await
}

pub async fn flush(conn: &mut Connection, http: reqwest::Client, account_id: &str, owner_id: &str) -> AppResult<usize> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else { return Ok(0) };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    flush_with_api(conn, &api, account_id, owner_id).await
}

/// Flush pending intents and verify acknowledged ones using an already
/// constructed API client. Returns 0 without network work when the account is
/// not sendable. A busy account lease is reported as a sync result with 0 sent
/// rather than an error so callers (scheduler tick) can simply try later.
pub async fn flush_with_api(conn: &mut Connection, api: &RestApi, account_id: &str, owner_id: &str) -> AppResult<usize> {
    let Some(token) = super::repository::acquire_lease(conn, account_id, owner_id, sync::LEASE_SECS, now_ts())? else {
        return Ok(0);
    };
    let mut lease = sync::LeaseGuard::new(account_id, owner_id, token);
    let result = async {
        let sent = states::flush_outbox(&mut *conn, api, account_id, token, 40, &mut lease).await?;
        let _ = states::verify_acknowledged(&mut *conn, api, account_id, &mut lease).await?;
        Ok::<usize, AppError>(sent)
    }.await;
    let _ = super::repository::release_lease(conn, account_id, owner_id, token);
    result
}

/// Lightweight background tick: retry pending Outbox delivery for every enabled,
/// verified account without necessarily doing a full pull. Network failures are
/// swallowed into the intent's own retry schedule; returns total attempts sent.
pub async fn flush_due_accounts(conn: &mut Connection, http: &reqwest::Client) -> usize {
    let mut total = 0usize;
    let accounts = match accounts::list_accounts(conn) { Ok(a) => a, Err(_) => return 0 };
    for acc in accounts {
        if !(acc.enabled && acc.auth_state == "ok") { continue; }
        let pending: i64 = conn.query_row(
            "SELECT COUNT(*) FROM miniflux_rest_outbox WHERE account_id = ?1 AND delivery_state IN ('pending','sending','acknowledged')",
            rusqlite::params![acc.account_id], |r| r.get(0),
        ).unwrap_or(0);
        if pending == 0 { continue; }
        let Ok(api) = api_client_for(&acc.base_url, &acc.secret_ref, Some(http.clone())) else { continue };
        if let Ok(n) = flush_with_api(&mut *conn, &api, &acc.account_id, &format!("papr-{}", std::process::id())).await {
            total += n;
        }
    }
    total
}

/// Accounts whose scheduled sync is due right now (read-only).
pub fn due_scheduled(conn: &Connection) -> AppResult<Vec<RestAccount>> {
    accounts::due_accounts(conn, now_ts())
}

/// Update automatic sync schedule for an account.
pub fn set_auto_sync(conn: &Connection, account_id: &str, enabled: bool, interval_min: Option<i64>) -> AppResult<RestAccount> {
    accounts::set_auto_sync(conn, account_id, enabled, interval_min)
}

/// Background scheduler entry: run one sync pass for a due account. If the
/// account lease is held by another process, defer its next attempt and return
/// a report with a partial reason instead of marking the account failed.
pub async fn run_scheduled_sync(conn: &mut Connection, http: reqwest::Client, account_id: &str, owner_id: &str) -> AppResult<SyncReport> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else {
        return Ok(SyncReport { account_id: account_id.to_string(), partial_reason: Some("account not sendable".into()), ..Default::default() });
    };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    match sync::sync_account(conn, &api, account_id, owner_id, "scheduled").await {
        Ok(report) => Ok(report),
        Err(e) if e.to_string().contains("restAccountBusy") => {
            accounts::defer_next_sync(conn, account_id, now_ts(), 60)?;
            Ok(SyncReport { account_id: account_id.to_string(), partial_reason: Some("account busy; deferred".into()), ..Default::default() })
        }
        Err(e) => Err(e),
    }
}

/// Explicit single-feed refresh through the server. Never used by local RSS.
/// Uses the same account-level lease as full sync so a scoped refresh cannot
/// interleave with another process's cursor/sync work.
pub async fn refresh_feed(conn: &mut Connection, http: reqwest::Client, account_id: &str, remote_feed_id: i64) -> AppResult<usize> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else { return Err(AppError::code("restAccountNotSendable")) };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    let owner = format!("refresh-{}", std::process::id());
    let Some(token) = super::repository::acquire_lease(conn, account_id, &owner, sync::LEASE_SECS, now_ts())? else {
        return Err(AppError::code("restAccountBusy"));
    };
    let mut lease = sync::LeaseGuard::new(account_id, &owner, token);
    let result = sync::refresh_remote_feed(&mut *conn, &api, account_id, remote_feed_id, &mut lease).await;
    let _ = super::repository::release_lease(conn, account_id, &owner, token);
    result
}

/// Explicit server-side full-text update followed by GET (authoritative).
pub async fn update_content(conn: &mut Connection, http: reqwest::Client, account_id: &str, remote_entry_id: i64) -> AppResult<bool> {
    let Some(acc) = accounts::sendable_account(conn, account_id)? else { return Err(AppError::code("restAccountNotSendable")) };
    let api = api_client_for(&acc.base_url, &acc.secret_ref, Some(http))?;
    let owner = format!("content-{}", std::process::id());
    let Some(token) = super::repository::acquire_lease(conn, account_id, &owner, sync::LEASE_SECS, now_ts())? else {
        return Err(AppError::code("restAccountBusy"));
    };
    let mut lease = sync::LeaseGuard::new(account_id, &owner, token);
    let result = sync::update_content_on_server(&mut *conn, &api, account_id, remote_entry_id, &mut lease).await;
    let _ = super::repository::release_lease(conn, account_id, &owner, token);
    result
}

/// Diagnostic capabilities for a newly supplied token without persisting it.
pub async fn test_connection(base_url: &str, token: &str) -> AppResult<(super::MeDto, Capabilities)> {
    let base = super::normalize_base_url(base_url)?;
    probe_identity(&base, token.trim()).await
}
