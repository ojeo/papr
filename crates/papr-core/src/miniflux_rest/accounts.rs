//! Account identity, secret reference management, binding revisions, and
//! exclusive-provider rules for the REST provider.

use super::{build_api_http_client, normalize_base_url, parse_version, ApiErrorKind, BASELINE_VERSION, MIN_ADVISORY_VERSION, RestApi, VersionDto};
use crate::db;
use crate::error::{AppError, AppResult};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

/// Secret reference stored in SQLite; the actual token lives in the OS secret store.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestAccount {
    pub account_id: String,
    pub base_url: String,
    pub remote_user_id: i64,
    pub remote_username: String,
    pub secret_ref: String,
    pub capability_version: Option<String>,
    pub binding_revision: i64,
    pub enabled: bool,
    pub auth_state: String,
    pub last_success_at: Option<String>,
    pub auto_extract: bool,
    pub auto_sync: bool,
    pub sync_interval_min: i64,
    pub next_sync_at: Option<i64>,
    pub last_sync_attempt_at: Option<i64>,
    pub last_sync_error: Option<String>,
}

fn now_ts() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// Simple RFC 4122-shaped v4 identifier without adding a new dependency.
pub fn new_uuid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0);
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let hi = nanos ^ (pid << 32) ^ c.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let lo = hi.rotate_left(29) ^ 0xA5A5_5A5A_1234_5678;
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        (hi >> 32) as u32, ((hi >> 16) & 0xffff) as u16, (hi & 0x0fff) as u16,
        ((lo >> 48) & 0x0fff) as u16, lo & 0xffff_ffff_ffff
    )
}

fn row_to_account(r: &rusqlite::Row) -> rusqlite::Result<RestAccount> {
    Ok(RestAccount {
        account_id: r.get(0)?, base_url: r.get(1)?, remote_user_id: r.get(2)?, remote_username: r.get(3)?,
        secret_ref: r.get(4)?, capability_version: r.get(5)?, binding_revision: r.get(6)?,
        enabled: r.get::<_, i64>(7)? != 0, auth_state: r.get(8)?, last_success_at: r.get(9)?,
        auto_extract: r.get::<_, i64>(10)? != 0,
        auto_sync: r.get::<_, i64>(11)? != 0,
        sync_interval_min: r.get(12)?,
        next_sync_at: r.get(13)?,
        last_sync_attempt_at: r.get(14)?,
        last_sync_error: r.get(15)?,
    })
}

const ACCOUNT_COLS: &str = "account_id, base_url, remote_user_id, remote_username, secret_ref, capability_version, binding_revision, enabled, auth_state, last_success_at, auto_extract, auto_sync, sync_interval_min, next_sync_at, last_sync_attempt_at, last_sync_error";

pub fn list_accounts(conn: &Connection) -> AppResult<Vec<RestAccount>> {
    let mut stmt = conn.prepare(&format!("SELECT {ACCOUNT_COLS} FROM miniflux_rest_accounts ORDER BY created_at, account_id"))?;
    let rows = stmt.query_map([], row_to_account)?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_account(conn: &Connection, account_id: &str) -> AppResult<RestAccount> {
    conn.query_row(&format!("SELECT {ACCOUNT_COLS} FROM miniflux_rest_accounts WHERE account_id = ?1"), params![account_id], row_to_account)
        .optional()?.ok_or_else(|| AppError::code("restAccountNotFound"))
}

pub fn find_by_identity(conn: &Connection, base_url: &str, remote_user_id: i64) -> AppResult<Option<RestAccount>> {
    Ok(conn.query_row(&format!("SELECT {ACCOUNT_COLS} FROM miniflux_rest_accounts WHERE base_url = ?1 AND remote_user_id = ?2"), params![base_url, remote_user_id], row_to_account).optional()?)
}

pub fn active_account(conn: &Connection) -> AppResult<Option<RestAccount>> {
    Ok(conn.query_row(&format!("SELECT {ACCOUNT_COLS} FROM miniflux_rest_accounts WHERE enabled = 1 LIMIT 1"), [], row_to_account).optional()?)
}

/// Network synchronization requires an enabled account that is verified and
/// not auth-blocked. Offline persistence of user intent does not require it.
pub fn sendable_account(conn: &Connection, account_id: &str) -> AppResult<Option<RestAccount>> {
    let acc = get_account(conn, account_id)?;
    if acc.enabled && acc.auth_state == "ok" { Ok(Some(acc)) } else { Ok(None) }
}

// ───────────────────────── OS-protected secret store ─────────────────────────

/// Store an API token under `secret_ref` in the OS credential store.
/// SQLite never stores the token. There is no plaintext fallback: if the OS
/// store is unavailable the operation fails with an explicit error.
pub fn secret_store_set(secret_ref: &str, token: &str) -> AppResult<()> {
    validate_secret_ref(secret_ref)?;
    platform_store::set(secret_ref, token)
}

pub fn secret_store_get(secret_ref: &str) -> AppResult<String> {
    validate_secret_ref(secret_ref)?;
    platform_store::get(secret_ref)
}

pub fn secret_store_delete(secret_ref: &str) -> AppResult<()> {
    validate_secret_ref(secret_ref)?;
    platform_store::delete(secret_ref)
}

fn validate_secret_ref(secret_ref: &str) -> AppResult<()> {
    if secret_ref.starts_with("papr:miniflux-rest:") && secret_ref.len() > "papr:miniflux-rest:".len() {
        Ok(())
    } else {
        Err(AppError::code("restInvalidSecretRef"))
    }
}

#[cfg(windows)]
mod platform_store {
    use crate::error::{AppError, AppResult};
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_NOT_FOUND};
    use windows_sys::Win32::Security::Credentials::{
        CredDeleteW, CredFree, CredReadW, CredWriteW, CREDENTIALW, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC,
    };

    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    pub fn set(target: &str, value: &str) -> AppResult<()> {
        let mut target_w = wide(target);
        let mut user_w = wide("papr");
        let mut blob = value.as_bytes().to_vec();
        if blob.len() > 2560 { return Err(AppError::code("restSecretTooLong")); }
        let cred = CREDENTIALW {
            Flags: 0,
            Type: CRED_TYPE_GENERIC,
            TargetName: target_w.as_mut_ptr(),
            Comment: std::ptr::null_mut(),
            LastWritten: windows_sys::Win32::Foundation::FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 },
            CredentialBlobSize: blob.len() as u32,
            CredentialBlob: blob.as_mut_ptr(),
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            AttributeCount: 0,
            Attributes: std::ptr::null_mut(),
            TargetAlias: std::ptr::null_mut(),
            UserName: user_w.as_mut_ptr(),
        };
        let ok = unsafe { CredWriteW(&cred, 0) };
        if ok == 0 {
            return Err(AppError::other(format!("restSecretStoreFailed: CredWriteW error {}", unsafe { GetLastError() })));
        }
        Ok(())
    }

    pub fn get(target: &str) -> AppResult<String> {
        let target_w = wide(target);
        let mut ptr: *mut CREDENTIALW = std::ptr::null_mut();
        let ok = unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut ptr) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            if err == ERROR_NOT_FOUND { return Err(AppError::code("restSecretNotFound")); }
            return Err(AppError::other(format!("restSecretStoreFailed: CredReadW error {err}")));
        }
        let result = unsafe {
            let cred = &*ptr;
            let bytes = std::slice::from_raw_parts(cred.CredentialBlob, cred.CredentialBlobSize as usize);
            String::from_utf8(bytes.to_vec())
        };
        unsafe { CredFree(ptr as *const _); }
        result.map_err(|_| AppError::code("restSecretUndecodable"))
    }

    pub fn delete(target: &str) -> AppResult<()> {
        let target_w = wide(target);
        let ok = unsafe { CredDeleteW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0) };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            if err == ERROR_NOT_FOUND { return Ok(()); }
            return Err(AppError::other(format!("restSecretStoreFailed: CredDeleteW error {err}")));
        }
        Ok(())
    }
}

#[cfg(not(windows))]
mod platform_store {
    use crate::error::{AppError, AppResult};
    pub fn set(_target: &str, _value: &str) -> AppResult<()> { Err(AppError::code("restSecretStoreUnavailable")) }
    pub fn get(_target: &str) -> AppResult<String> { Err(AppError::code("restSecretStoreUnavailable")) }
    pub fn delete(_target: &str) -> AppResult<()> { Err(AppError::code("restSecretStoreUnavailable")) }
}

// ───────────────────────── capability + version gate ─────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capabilities {
    pub version: String,
    pub parsed: Option<(u32, u32, u32)>,
    pub ids_endpoint: bool,
    pub absolute_starred: bool,
    pub fetch_content: bool,
    pub supported: bool,
    pub advisory_only: bool,
}

pub fn evaluate_capabilities(version: &VersionDto) -> Capabilities {
    let parsed = parse_version(&version.version);
    let at_least = |min: (u32, u32, u32)| parsed.is_some_and(|v| v >= min);
    let ids_endpoint = at_least(MIN_ADVISORY_VERSION);
    let absolute_starred = at_least(MIN_ADVISORY_VERSION);
    let supported = at_least(MIN_ADVISORY_VERSION);
    let advisory_only = parsed.is_some_and(|v| v >= MIN_ADVISORY_VERSION && v < BASELINE_VERSION);
    Capabilities {
        version: version.version.clone(),
        parsed,
        ids_endpoint,
        absolute_starred,
        fetch_content: at_least((2, 2, 8)),
        supported,
        advisory_only,
    }
}

/// Build an API client for an account using its OS-stored token.
pub fn api_client_for(base_url: &str, secret_ref: &str, http: Option<reqwest::Client>) -> AppResult<RestApi> {
    let token = secret_store_get(secret_ref)?;
    let client = match http {
        Some(c) => c,
        None => build_api_http_client(30, &db_net_proxy()),
    };
    Ok(RestApi::new(client, base_url, token))
}

fn db_net_proxy() -> String { std::env::var("PAPR_NET_PROXY").unwrap_or_default() }

/// Verify a token against `/v1/me` without any write side effect. Returns the
/// identity and version capabilities; never stores anything by itself.
pub async fn probe_identity(base_url: &str, token: &str) -> AppResult<(super::MeDto, Capabilities)> {
    let http = build_api_http_client(30, &db_net_proxy());
    let api = RestApi::new(http, base_url, token.to_string());
    let me = api.me().await.map_err(map_probe_error)?;
    let caps = match api.version().await {
        Ok(v) => evaluate_capabilities(&v),
        Err(e) if matches!(e.kind, ApiErrorKind::NotFound | ApiErrorKind::Protocol) => {
            Capabilities { version: String::new(), parsed: None, ids_endpoint: false, absolute_starred: false, fetch_content: false, supported: false, advisory_only: false }
        }
        Err(e) => return Err(e.into()),
    };
    Ok((me, caps))
}

fn map_probe_error(e: super::ApiError) -> AppError {
    let code = match e.kind {
        ApiErrorKind::Unauthorized => "restUnauthorized",
        ApiErrorKind::Forbidden => "restForbidden",
        _ => "restConnectFailed",
    };
    AppError::Other(format!("{code}: {}", super::redact_secrets(&e.detail)))
}

/// Whether an old GReader-style connection is configured in settings.
pub fn legacy_greader_configured(conn: &Connection) -> bool {
    db::get_setting(conn, "freshrss_url").ok().flatten().map(|v| !v.trim().is_empty()).unwrap_or(false)
}

/// Result of a token-only login attempt, with the first-sync trigger left to
/// the caller (the command layer can start it in the background).
#[derive(Debug, Clone, Serialize)]
pub struct ConnectOutcome {
    pub account_id: String,
    pub base_url: String,
    pub remote_user_id: i64,
    pub remote_username: String,
    pub capabilities: Capabilities,
    pub already_existed: bool,
}

/// Persist a verified REST account transactionally. Enforces the first-version
/// single-active-account rule and the legacy GReader mutual exclusion in the
/// backend. Atomically retires scheduling eligibility for any conflicting old
/// GReader connection without deleting its config/queue.
pub fn save_verified_account(
    conn: &Connection,
    base_url: &str,
    token: &str,
    me: &super::MeDto,
    caps: &Capabilities,
) -> AppResult<(RestAccount, bool)> {
    if !caps.supported {
        return Err(AppError::Other(format!("restUnsupportedVersion: {}", if caps.version.is_empty() { "unknown version" } else { &caps.version })));
    }
    let base = normalize_base_url(base_url)?;
    let existing = find_by_identity(conn, &base, me.id)?;
    let already_existed = existing.is_some();
    if let Some(other) = active_account(conn)? {
        if existing.as_ref().map(|a| a.account_id.as_str()) != Some(other.account_id.as_str()) {
            return Err(AppError::code("restOnlyOneActiveAccount"));
        }
    }
    if legacy_greader_configured(conn) && !db::setting_flag(conn, "freshrss_network_disabled", false) {
        return Err(AppError::code("restConflictLegacySync"));
    }
    let tx = conn.unchecked_transaction()?;
    let account_id;
    let secret_ref;
    if let Some(acc) = &existing {
        account_id = acc.account_id.clone();
        secret_ref = acc.secret_ref.clone();
        secret_store_set(&secret_ref, token)?;
        // Same verified identity: bump the binding epoch and move the
        // already-pending local state onto it in this same transaction.
        // Otherwise an offline read/star queued before reconnect keeps the
        // old binding_revision and is refused forever by claim_intent.
        revalidate_existing_account(&tx, &account_id, me, caps)?;
    } else {
        account_id = new_uuid();
        secret_ref = format!("papr:miniflux-rest:{account_id}");
        secret_store_set(&secret_ref, token)?;
        tx.execute(
            "INSERT INTO miniflux_rest_accounts
                (account_id, base_url, remote_user_id, remote_username, secret_ref,
                 capability_version, binding_revision, enabled, auth_state, last_success_at, auto_extract, auto_sync, sync_interval_min)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 1, 'ok', NULL, 0, 1, 10)",
            params![account_id, base, me.id, me.username, secret_ref, caps.version],
        )?;
    }
    tx.execute("UPDATE miniflux_rest_accounts SET enabled = 0 WHERE account_id <> ?1 AND enabled = 1", params![account_id])?;
    tx.execute(
        "INSERT INTO miniflux_rest_account_state(account_id) VALUES (?1)
         ON CONFLICT(account_id) DO NOTHING",
        params![account_id],
    )?;
    tx.commit()?;
    let acc = get_account(conn, &account_id)?;
    Ok((acc, already_existed))
}

/// Database half of verifying an already-known account after a successful
/// `/v1/me` probe. The probe established that this is the same identity
/// (`base_url` + remote numeric user id), so reconnect is not an account
/// switch: bump the binding fence (in-flight workers with the old epoch still
/// cannot commit) and rebase all pending account state onto the new epoch.
///
/// Explicit conflict states (`diverged` / `paused`) keep their state and
/// still require a user decision; only their epoch moves so a later
/// "retry_local" can claim them. `miniflux_rest_delivery_attempts` stays
/// untouched: it is an audit record of what was sent under the old epoch.
pub(crate) fn revalidate_existing_account(
    conn: &Connection,
    account_id: &str,
    me: &super::MeDto,
    caps: &Capabilities,
) -> AppResult<()> {
    let old_revision: i64 = conn.query_row(
        "SELECT binding_revision FROM miniflux_rest_accounts WHERE account_id = ?1",
        params![account_id],
        |r| r.get(0),
    )?;
    let new_revision = old_revision + 1;
    conn.execute(
        "UPDATE miniflux_rest_accounts
            SET remote_username = ?2, capability_version = ?3, enabled = 1,
                auth_state = 'ok', next_sync_at = NULL, last_sync_error = NULL,
                binding_revision = ?4, remote_user_id = ?5
          WHERE account_id = ?1",
        params![account_id, me.username, caps.version, new_revision, me.id],
    )?;
    // Every queue item stamped with an older epoch was either stranded by a
    // previous reconnect or written while disconnected. Same-identity
    // reconnect must resume it, so re-stamp the whole account queue.
    conn.execute(
        "UPDATE miniflux_rest_outbox SET binding_revision = ?2 WHERE account_id = ?1 AND binding_revision <> ?2",
        params![account_id, new_revision],
    )?;
    conn.execute(
        "UPDATE miniflux_rest_pending_entries SET binding_revision = ?2 WHERE account_id = ?1 AND binding_revision <> ?2",
        params![account_id, new_revision],
    )?;
    conn.execute(
        "UPDATE miniflux_rest_cursors SET binding_revision = ?2 WHERE account_id = ?1 AND binding_revision <> ?2",
        params![account_id, new_revision],
    )?;
    Ok(())
}

/// Disable an account for network sync but keep its content, identity mapping
/// and any offline pending intent. Never deletes credentials or queued work.
pub fn disconnect_account(conn: &Connection, account_id: &str) -> AppResult<()> {
    let _ = get_account(conn, account_id)?;
    conn.execute(
        "UPDATE miniflux_rest_accounts SET enabled = 0, auth_state = 'disconnected' WHERE account_id = ?1",
        params![account_id],
    )?;
    Ok(())
}

/// Pause network sync after auth failure; local reading and intent capture stay available.
pub fn mark_auth_failed(conn: &Connection, account_id: &str) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_accounts SET auth_state = 'auth_failed' WHERE account_id = ?1", params![account_id])?;
    Ok(())
}

pub fn mark_ok(conn: &Connection, account_id: &str) -> AppResult<()> {
    conn.execute(
        "UPDATE miniflux_rest_accounts SET auth_state = 'ok', last_success_at = datetime('now'),
                next_sync_at = strftime('%s','now') + MAX(sync_interval_min, 1) * 60, last_sync_error = NULL
          WHERE account_id = ?1",
        params![account_id],
    )?;
    Ok(())
}

/// Parse the optional Retry-After suffix attached by From<ApiError>. This is
/// kept out-of-band from the stable error code so callers never need to parse
/// arbitrary server messages.
fn retry_after_from_error(error: &str) -> Option<i64> {
    error.split_whitespace().find_map(|part| part.strip_prefix("retry_after=").and_then(|v| v.parse::<i64>().ok())).filter(|v| *v > 0)
}

/// Begin one acquired sync attempt and update the last-attempt timestamp.
pub fn begin_sync_run(conn: &Connection, account_id: &str, kind: &str, now: i64) -> AppResult<i64> {
    conn.execute(
        "INSERT INTO miniflux_rest_sync_runs (account_id, kind, state, counts_json, started_at)
         VALUES (?1, ?2, 'running', '{}', datetime(?3, 'unixepoch'))",
        params![account_id, kind, now],
    )?;
    let run_id = conn.last_insert_rowid();
    conn.execute(
        "UPDATE miniflux_rest_accounts SET last_sync_attempt_at = ?2 WHERE account_id = ?1",
        params![account_id, now],
    )?;
    Ok(run_id)
}

/// Finish a sync run with a bounded, redacted error and serialized counts.
pub fn finish_sync_run(conn: &Connection, run_id: i64, state: &str, counts_json: &str, error: Option<&str>) -> AppResult<()> {
    let safe_error = error.map(|e| super::redact_secrets(e).chars().take(500).collect::<String>());
    conn.execute(
        "UPDATE miniflux_rest_sync_runs
            SET state = ?2, counts_json = ?3, finished_at = datetime('now'), safe_error = ?4
          WHERE run_id = ?1",
        params![run_id, state, counts_json, safe_error],
    )?;
    Ok(())
}

/// Record a failed sync attempt. The current failed run is already persisted by
/// finish_sync_run, so exponential backoff uses the real consecutive failure
/// count rather than an always-zero placeholder. A server-provided
/// Retry-After takes precedence (bounded to 24h).
pub fn mark_sync_failure(conn: &Connection, account_id: &str, error: &str) -> AppResult<()> {
    let acc = get_account(conn, account_id)?;
    let now = now_ts();
    // Truly consecutive failures: only failed runs after the most recent
    // successful run count toward the exponential step.
    let failed_attempts: i64 = conn.query_row(
        "SELECT COUNT(*) FROM miniflux_rest_sync_runs
          WHERE account_id = ?1 AND state = 'failed'
            AND run_id > COALESCE((SELECT MAX(run_id) FROM miniflux_rest_sync_runs WHERE account_id = ?1 AND state = 'succeeded'), 0)",
        params![account_id], |r| r.get(0),
    ).unwrap_or(0);
    let shift = failed_attempts.saturating_sub(1).clamp(0, 4) as u32;
    let backoff_min = (5i64 << shift).min(acc.sync_interval_min.max(1) * 6).min(360);
    let delay_secs = retry_after_from_error(error)
        .map(|s| s.clamp(30, 24 * 3600))
        .unwrap_or(backoff_min * 60);
    let clean: String = super::redact_secrets(error).chars().take(500).collect();
    conn.execute(
        "UPDATE miniflux_rest_accounts SET last_sync_attempt_at = ?2, last_sync_error = ?3, next_sync_at = ?4 WHERE account_id = ?1",
        params![account_id, now, clean, now + delay_secs],
    )?;
    Ok(())
}

/// Configure automatic synchronization for an account. Interval is clamped to
/// [5, 1440] minutes; disabling clears the due time. At least one interval is
/// re-evaluated by the scheduler on its next tick (desktop polls every 30s).
pub fn set_auto_sync(conn: &Connection, account_id: &str, enabled: bool, interval_min: Option<i64>) -> AppResult<RestAccount> {
    let acc = get_account(conn, account_id)?;
    let interval = interval_min.map(|m| m.clamp(5, 1440)).unwrap_or(acc.sync_interval_min.max(5));
    let due: Option<i64> = if enabled {
        // NULL means "due on the first tick" for accounts that have never synced.
        acc.last_success_at.as_ref().map(|_| now_ts() + interval * 60)
    } else { None };
    conn.execute(
        "UPDATE miniflux_rest_accounts SET auto_sync = ?2, sync_interval_min = ?3, next_sync_at = ?4 WHERE account_id = ?1",
        params![account_id, enabled as i64, interval, due],
    )?;
    get_account(conn, account_id)
}

/// Accounts eligible for a scheduled sync right now: enabled, verified, auto
/// sync on, and due by interval or never synced. Read-only selection; the
/// sync itself still acquires the DB task lease.
pub fn due_accounts(conn: &Connection, now: i64) -> AppResult<Vec<RestAccount>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {ACCOUNT_COLS} FROM miniflux_rest_accounts
          WHERE enabled = 1 AND auth_state = 'ok' AND auto_sync = 1
            AND (next_sync_at IS NULL OR next_sync_at <= ?1)
            AND COALESCE((SELECT s.sync_pause_requested FROM miniflux_rest_account_state s
                           WHERE s.account_id = miniflux_rest_accounts.account_id), 0) = 0
          ORDER BY COALESCE(next_sync_at, 0), created_at"
    ))?;
    let rows = stmt.query_map(params![now], row_to_account)?.collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// Cooperative control flags for long-running sync loops. Only read at batch
/// boundaries; a pause or cancel never interrupts an in-flight DB transaction.
pub fn sync_control_flags(conn: &Connection, account_id: &str) -> AppResult<(bool, bool)> {
    let row: Option<(i64, i64)> = conn.query_row(
        "SELECT sync_pause_requested, sync_cancel_requested FROM miniflux_rest_account_state WHERE account_id = ?1",
        params![account_id], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    Ok(row.map(|(p, c)| (p != 0, c != 0)).unwrap_or((false, false)))
}

pub fn set_sync_paused(conn: &Connection, account_id: &str, paused: bool) -> AppResult<()> {
    let _ = get_account(conn, account_id)?;
    conn.execute(
        "UPDATE miniflux_rest_account_state SET sync_pause_requested = ?2,
                sync_cancel_requested = CASE WHEN ?2 = 0 THEN 0 ELSE sync_cancel_requested END
          WHERE account_id = ?1",
        params![account_id, paused as i64],
    )?;
    if !paused {
        // Resuming should take effect on the next scheduler tick, not wait for
        // the old interval's next_sync_at.
        conn.execute("UPDATE miniflux_rest_accounts SET next_sync_at = NULL WHERE account_id = ?1", params![account_id])?;
    }
    Ok(())
}

pub fn request_sync_cancel(conn: &Connection, account_id: &str) -> AppResult<()> {
    let _ = get_account(conn, account_id)?;
    conn.execute(
        "UPDATE miniflux_rest_account_state SET sync_cancel_requested = 1 WHERE account_id = ?1",
        params![account_id],
    )?;
    Ok(())
}

pub fn clear_sync_cancel(conn: &Connection, account_id: &str) -> AppResult<()> {
    conn.execute(
        "UPDATE miniflux_rest_account_state SET sync_cancel_requested = 0 WHERE account_id = ?1",
        params![account_id],
    )?;
    Ok(())
}

/// If a due account's network sync cannot start because a lease is held by
/// another process, defer its next attempt without marking the run failed.
pub fn defer_next_sync(conn: &Connection, account_id: &str, now: i64, delay_secs: i64) -> AppResult<()> {
    conn.execute(
        "UPDATE miniflux_rest_accounts SET next_sync_at = COALESCE(next_sync_at, ?2), next_sync_at = CASE WHEN next_sync_at IS NULL OR next_sync_at <= ?2 THEN ?3 ELSE next_sync_at END WHERE account_id = ?1",
        params![account_id, now, now + delay_secs.max(30)],
    )?;
    Ok(())
}

/// Maintenance due offsets persisted in `miniflux_rest_account_state`.
pub fn is_state_reconcile_due(conn: &Connection, account_id: &str, now: i64) -> AppResult<bool> {
    let last: Option<i64> = conn.query_row("SELECT last_state_reconcile_at FROM miniflux_rest_account_state WHERE account_id = ?1", params![account_id], |r| r.get(0)).optional()?.flatten();
    let interval_min = crate::db::get_setting(conn, "rest_state_reconcile_interval_min")
        .ok()
        .flatten()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(45)
        .clamp(5, 24 * 60);
    Ok(last.is_none_or(|t| now - t >= interval_min * 60))
}

pub fn mark_state_reconciled_at(conn: &Connection, account_id: &str, now: i64) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_account_state SET last_state_reconcile_at = ?2 WHERE account_id = ?1", params![account_id, now])?;
    Ok(())
}

pub fn is_membership_check_due(conn: &Connection, account_id: &str, now: i64) -> AppResult<bool> {
    let last: Option<i64> = conn.query_row("SELECT last_membership_check_at FROM miniflux_rest_account_state WHERE account_id = ?1", params![account_id], |r| r.get(0)).optional()?.flatten();
    Ok(last.is_none_or(|t| now - t >= 24 * 3600))
}

pub fn mark_membership_checked_at(conn: &Connection, account_id: &str, now: i64) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_account_state SET last_membership_check_at = ?2 WHERE account_id = ?1", params![account_id, now])?;
    Ok(())
}

/// Called on connect/enable to force an immediate scheduled fetch.
/// Force the next sync to run both the state and membership checks even
/// when their periodic throttles are not due (explicit "check now").
pub fn request_full_validation(conn: &Connection, account_id: &str) -> AppResult<()> {
    conn.execute(
        "UPDATE miniflux_rest_account_state SET last_state_reconcile_at = NULL, last_membership_check_at = NULL WHERE account_id = ?1",
        params![account_id],
    )?;
    Ok(())
}

pub fn request_sync_now(conn: &Connection, account_id: &str) -> AppResult<()> {
    conn.execute("UPDATE miniflux_rest_accounts SET next_sync_at = NULL WHERE account_id = ?1", params![account_id])?;
    Ok(())
}

/// Enable or disable REST-only automatic client-side extraction. Default OFF
/// and never inherited from global/local RSS preferences.
pub fn set_auto_extract(conn: &Connection, account_id: &str, enabled: bool) -> AppResult<()> {
    let _ = get_account(conn, account_id)?;
    conn.execute("UPDATE miniflux_rest_accounts SET auto_extract = ?2 WHERE account_id = ?1", params![account_id, enabled as i64])?;
    Ok(())
}

pub fn auto_extract_enabled(conn: &Connection, account_id: &str) -> AppResult<bool> {
    Ok(get_account(conn, account_id)?.auto_extract)
}

/// Explicit, separately confirmed local cleanup of one REST account. Freezes
/// tasks by removing the lease, clears content/mappings/queues/cursors in one
/// transaction, then removes the OS secret in a recoverable follow-up step.
pub fn clear_account_data(conn: &Connection, account_id: &str) -> AppResult<()> {
    let acc = get_account(conn, account_id)?;
    let tx = conn.unchecked_transaction()?;
    tx.execute(
        "DELETE FROM articles WHERE feed_id IN (SELECT id FROM feeds WHERE source_account_id = ?1)",
        params![account_id],
    )?;
    tx.execute("DELETE FROM miniflux_rest_task_leases WHERE account_id = ?1", params![account_id])?;
    // Capture the locally mirrored category folders before deleting the account:
    // category links use ON DELETE RESTRICT on local_folder_id, so folders must
    // be removed only after the account row has cascaded those links.
    let folder_ids: Vec<i64> = {
        let mut stmt = tx.prepare("SELECT local_folder_id FROM miniflux_rest_category_links WHERE account_id = ?1")?;
        let ids = stmt.query_map(params![account_id], |r| r.get(0))?.collect::<Result<Vec<i64>, _>>()?;
        ids
    };
    tx.execute("DELETE FROM feeds WHERE source_account_id = ?1", params![account_id])?;
    tx.execute("DELETE FROM miniflux_rest_accounts WHERE account_id = ?1", params![account_id])?;
    for folder_id in folder_ids {
        // Preserve a folder that still contains local feeds; only account-owned
        // empty mirrored folders are removed.
        tx.execute("DELETE FROM folders WHERE id = ?1 AND NOT EXISTS (SELECT 1 FROM feeds WHERE folder_id = ?1)", params![folder_id])?;
    }
    tx.commit()?;
    let _ = secret_store_delete(&acc.secret_ref);
    Ok(())
}

pub fn touch_now() -> i64 { now_ts() }
