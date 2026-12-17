//! The desktop refresh scheduler: a Tauri-aware wrapper around the UI-free
//! [`papr_core::ingestion::refresh::refresh_core`].
//!
//! `refresh_all` adds what only the desktop app needs — single-flight locking,
//! a progress channel to the webview, new-article notifications, FreshRSS sync
//! and tray/badge updates — while the actual fetch/parse/ingest pipeline lives
//! in `papr-core` so the agent CLI can drive the same code headlessly.

use crate::error::AppResult;
use crate::ingestion::refresh;
use crate::models::RefreshProgress;
use crate::state::AppState;
use rusqlite::OptionalExtension;
use crate::{notify, sync, tray};
use std::time::Duration;
use tauri::{ipc::Channel, AppHandle, Emitter, Manager};

// Re-exported so existing callers (`commands`, `tray`) keep referring to
// `scheduler::RefreshScope` / `scheduler::NEWSLETTER_POLL_TIMEOUT_SECS`.
pub use refresh::{RefreshScope, NEWSLETTER_POLL_TIMEOUT_SECS};

/// Refresh feeds selected by `scope`, streaming per-feed progress over
/// `progress` when provided, then running the desktop-only tail: emit
/// `feeds-updated`, notify, reconcile with FreshRSS, and refresh the tray.
/// Returns the new-article count.
pub async fn refresh_all(
    app: &AppHandle,
    progress: Option<Channel<RefreshProgress>>,
    wait_if_busy: bool,
    scope: RefreshScope,
) -> AppResult<usize> {
    let state = app.state::<AppState>();

    // Only one refresh at a time: the manual command and the periodic scheduler
    // would otherwise duplicate every fetch. `wait_if_busy` callers (OPML
    // import) queue behind an in-flight run so their freshly added feeds still
    // get fetched; everyone else bows out cleanly.
    let _refresh_guard = if wait_if_busy {
        state.refresh_lock.lock().await
    } else {
        match state.refresh_lock.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                log::debug!("refresh already in progress; skipping this run");
                if let Some(p) = &progress {
                    let _ = p.send(RefreshProgress::Started { total: 0 });
                    let _ = p.send(RefreshProgress::Finished { new_articles: 0 });
                }
                return Ok(0);
            }
        }
    };

    let client = state.http();
    let summary = refresh::refresh_core(&state.db, &client, scope, |event| {
        if let Some(p) = &progress {
            let _ = p.send(event);
        }
    })
    .await?;

    // Background scheduler with nothing due this cycle: bow out before the
    // heavier tail (sync, notifications, tray) so an idle tick is genuinely idle.
    if !summary.ran {
        return Ok(0);
    }

    let total_new = summary.new_articles;
    let _ = app.emit("feeds-updated", total_new);

    notify::notify_new_articles(app, total_new).await;

    // Reconcile read/starred state with the sync server, if one is connected.
    // A sync mutates article state and may add feeds, so emit `feeds-updated`
    // again afterwards — the first emit fired before the sync touched the DB.
    match sync::run_if_connected(&state.db, &client).await {
        Ok(true) => {
            let _ = app.emit("feeds-updated", 0);
        }
        Ok(false) => {}
        Err(e) => log::warn!("sync failed: {e}"),
    }

    notify::update_badge(app).await;
    tray::refresh(app).await;
    Ok(total_new)
}

/// Refresh REST-managed sources selected by a manual/local refresh scope.
/// REST sources never enter the local RSS fetch pipeline; they are refreshed
/// through the Miniflux API only. Returns the number of entries processed.
pub async fn refresh_rest_for_scope(app: &AppHandle, scope: RefreshScope) -> AppResult<usize> {
    let state = app.state::<AppState>();
    let http = state.http();
    // Manual REST actions must not sit behind a long background sync waiting on
    // the connection mutex. Return an explicit busy error so the UI reports it
    // instead of silently pretending the refresh completed.
    let mut conn = match state.rest_db.try_lock() {
        Ok(guard) => guard,
        Err(_) => return Err(crate::error::AppError::code("restAccountBusy")),
    };
    let mut total = 0usize;
    match scope {
        RefreshScope::Feed(feed_id) => {
            let link: Option<(String, i64)> = conn.query_row(
                "SELECT account_id, remote_feed_id FROM miniflux_rest_feed_links WHERE local_feed_id = ?1",
                rusqlite::params![feed_id], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            if let Some((account, remote_feed_id)) = link {
                total += crate::miniflux_rest::service::refresh_feed(&mut *conn, http, &account, remote_feed_id).await?;
            }
        }
        RefreshScope::Folder(folder_id) => {
            let links: Vec<(String, i64)> = {
                let mut stmt = conn.prepare(
                    "SELECT fl.account_id, fl.remote_feed_id FROM miniflux_rest_feed_links fl JOIN feeds f ON f.id = fl.local_feed_id WHERE f.folder_id = ?1",
                )?;
                let rows = stmt.query_map(rusqlite::params![folder_id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<Vec<_>, _>>()?;
                rows
            };
            for (account, remote_feed_id) in links {
                total += crate::miniflux_rest::service::refresh_feed(&mut *conn, http.clone(), &account, remote_feed_id).await?;
            }
        }
        RefreshScope::All | RefreshScope::Due => {
            // Whole-library manual refresh: sync every enabled, verified REST account.
            // Due is driven by the dedicated REST scheduler loop with the account's
            // own interval; do not trigger all REST accounts from the local RSS tick.
            if scope == RefreshScope::All {
                let accounts: Vec<String> = {
                    let mut stmt = conn.prepare("SELECT account_id FROM miniflux_rest_accounts WHERE enabled = 1 AND auth_state = 'ok'")?;
                    let rows = stmt.query_map([], |r| r.get(0))?.collect::<Result<Vec<_>, _>>()?;
                    rows
                };
                let mut failures = Vec::new();
                for account in accounts {
                    // This is a manual full-library refresh: classify the run as
                    // manual and surface failures instead of leaving the user
                    // with a misleading "up to date" toast.
                    match crate::miniflux_rest::service::run_sync(&mut *conn, http.clone(), &account, &format!("manual-{}", std::process::id())).await {
                        Ok(r) => {
                            if matches!(r.partial_reason.as_deref(), Some(reason) if reason.contains("paused") || reason.contains("canceled")) {
                                failures.push(format!("{account}: {}", r.partial_reason.unwrap_or_default()));
                            } else {
                                total += r.new_entries;
                            }
                        }
                        Err(e) => {
                            log::warn!("REST refresh failed for {account}: {e}");
                            failures.push(format!("{}: {}", account, e));
                        }
                    }
                }
                if !failures.is_empty() {
                    return Err(crate::error::AppError::Other(format!("restRefreshFailed: {}", failures.join("; "))));
                }
            }
        }
    }
    Ok(total)
}

/// How often the background loop wakes to look for *due* feeds. Each tick is a
/// cheap indexed query (and an early return when nothing is due), so a short,
/// fixed cadence keeps per-feed intervals honoured to within one tick.
const SCHEDULER_TICK: Duration = Duration::from_secs(60);

/// How often the periodic REST maintenance loop wakes up. Independent from the
/// local RSS refresh loop and the account state mutex: long REST syncs never
/// block local RSS refresh or UI commands. Each tick first flushes pending
/// Outbox intents/ACK verification, then runs any due REST account using the
/// per-account DB lease (single-flight across GUI, CLI and timer).
const REST_TICK: Duration = Duration::from_secs(30);

async fn rest_scheduler_tick(app: &AppHandle) {
    // Deliver pending intents (e.g. offline read/star edits, retries after
    // connectivity returns) even when no full account sync is due yet.
    let _ = crate::commands::miniflux_rest_flush_due(app.clone()).await;

    let due = {
        let state = app.state::<AppState>();
        let reader = state.read().await;
        crate::commands::miniflux_rest_scheduler_due(&reader)
    };
    for account in due {
        let account_id = account.account_id.clone();
        match crate::commands::miniflux_rest_run_scheduled(app.clone(), account_id.clone()).await {
            Ok(report) => {
                if report.bootstrap_complete && report.new_entries > 0 {
                    crate::notify::notify_new_articles(app, report.new_entries).await;
                }
                if report.new_entries > 0 || report.state_observed > 0 {
                    let _ = app.emit("feeds-updated", report.new_entries);
                }
                if let Some(reason) = &report.partial_reason {
                    log::info!("REST scheduled sync {account_id} partial: {reason}");
                }
            }
            Err(e) => log::warn!("REST scheduled sync failed for {account_id}: {e}"),
        }
    }
    let state = app.state::<AppState>();
    crate::notify::update_badge(app).await;
    let _ = crate::tray::refresh(app).await;
    let _ = state;
}

/// Spawn the dedicated REST scheduler loop (desktop process resident).
pub fn spawn_rest_scheduler(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(Duration::from_secs(10)).await;
        loop {
            rest_scheduler_tick(&app).await;
            tokio::time::sleep(REST_TICK).await;
        }
    });
}

/// Spawn the background refresh loop. The app must stay resident (tray) for this
/// to run — macOS does not execute the process after the app is quit.
pub fn spawn_scheduler(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(Duration::from_secs(8)).await;
        loop {
            if let Err(e) = refresh_all(&app, None, false, RefreshScope::Due).await {
                log::warn!("scheduled refresh failed: {e}");
            }
            tokio::time::sleep(SCHEDULER_TICK).await;
        }
    });
}
