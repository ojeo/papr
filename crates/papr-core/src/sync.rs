//! Synchronisation over the Google Reader compatible API.
//!
//! Supports FreshRSS and Miniflux, but the two servers only share a subset
//! of the protocol: FreshRSS serves items through `stream/contents/{stream}`
//! while Miniflux implements `stream/items/ids` plus `stream/items/contents`.
//! Miniflux answers every unimplemented path under `/reader/api/0/` with
//! HTTP 200 and a JSON `[]`, so responses are validated strictly before they
//! are allowed to drive local state reconciliation.
//!
//! Flow: `ClientLogin` for an auth token, push queued local read/starred
//! changes via `edit-tag`, converge subscriptions, then pull the complete
//! unread and starred sets and reconcile local state against them.

use crate::db::{self, RemoteArticleDetails, RemoteSyncItem};
use crate::error::{AppError, AppResult};
use crate::ingestion::parse;
use crate::models::Enclosure;
use crate::sanitize;
use reqwest::{Client, RequestBuilder, Response};
use rusqlite::Connection;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use tokio::sync::Mutex;

/// The writer connection behind an async mutex — what every sync function reads
/// and writes through. The desktop app passes `state.db`; the CLI passes the
/// connection it opened. Paired with a shared [`Client`] for the HTTP calls.
type Db = Mutex<Connection>;

const READ_TAG: &str = "user/-/state/com.google/read";
const STARRED_TAG: &str = "user/-/state/com.google/starred";
const READING_LIST: &str = "user/-/state/com.google/reading-list";
const STREAM_PAGE_SIZE: &str = "1000";
/// Upper bound on pages fetched for one stream. Reaching it is reported as an
/// error instead of silently reconciling against a truncated set.
const MAX_STREAM_PAGES: usize = 500;
/// Miniflux accepts repeated `i` parameters on `stream/items/contents`; keep
/// each POST comfortably small for proxies and the Go form parser.
const MINIFLUX_CONTENTS_BATCH: usize = 100;
const MINIFLUX_LONG_ID_PREFIX: &str = "tag:google.com,2005:reader/item/";

/// Which GReader-compatible backend the user is connected to. Besides the API
/// root, the article-list endpoints differ per provider: FreshRSS has
/// `stream/contents/{stream}`, Miniflux has `stream/items/ids` followed by
/// `stream/items/contents`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Provider {
    FreshRss,
    Miniflux,
}

impl Provider {
    /// Path segment to append to the user-supplied server URL to reach the
    /// GReader API root. Miniflux serves `/accounts/ClientLogin` and
    /// `/reader/api/0/...` straight off the server root, so its suffix is
    /// empty.
    fn path_suffix(self) -> &'static str {
        match self {
            Provider::FreshRss => "/api/greader.php",
            Provider::Miniflux => "",
        }
    }

    /// Parse the persisted setting. Missing / unknown → FreshRss, so older
    /// installs (where this setting didn't exist) keep working unchanged.
    fn from_setting(s: Option<&str>) -> Self {
        match s.unwrap_or("").trim() {
            "miniflux" => Provider::Miniflux,
            _ => Provider::FreshRss,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Provider::FreshRss => "freshrss",
            Provider::Miniflux => "miniflux",
        }
    }
}

/// Normalise a user-supplied server URL to its GReader API root for the
/// chosen provider. Idempotent: if the user already typed the full path,
/// don't append it again.
fn greader_base(url: &str, provider: Provider) -> String {
    let t = url.trim().trim_end_matches('/');
    let suffix = provider.path_suffix();
    if t.ends_with(suffix) || t.contains(&format!("{suffix}/")) {
        t.to_string()
    } else {
        format!("{t}{suffix}")
    }
}

/// Identity of the connected server account. Remote item ids are only unique
/// within one server/account namespace (and FreshRSS's stream URL differs from
/// Miniflux's item-id API), so links are scoped by this key. Delegates to the
/// database helper so push and pull always compute the same account key.
fn account_key(url: &str, user: &str, provider: Provider) -> String {
    db::sync_account_key(provider.as_str(), url, user)
}

/// An authenticated GReader session.
struct Session {
    base: String,
    auth: String,
    token: String,
}

impl Session {
    fn get(&self, http: &Client, path: &str) -> RequestBuilder {
        http.get(format!("{}/reader/api/0/{path}", self.base))
            .header("Authorization", format!("GoogleLogin auth={}", self.auth))
    }
    fn post(&self, http: &Client, path: &str) -> RequestBuilder {
        http.post(format!("{}/reader/api/0/{path}", self.base))
            .header("Authorization", format!("GoogleLogin auth={}", self.auth))
    }
}

/// Exchange username + password for a long-lived auth token.
async fn client_login(http: &Client, base: &str, user: &str, pass: &str) -> AppResult<String> {
    let resp = http
        .post(format!("{base}/accounts/ClientLogin"))
        .form(&[("Email", user), ("Passwd", pass)])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AppError::code("freshrssLoginFailed"));
    }
    let body = resp.text().await?;
    body.lines()
        .find_map(|l| l.strip_prefix("Auth="))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::code("freshrssNoToken"))
}

/// Build a session from an existing auth token by fetching a fresh write
/// (edit-tag) token. Fails fast if the auth token is no longer valid.
async fn session_with_token(http: &Client, base: &str, auth: String) -> AppResult<Session> {
    let token = http
        .get(format!("{base}/reader/api/0/token"))
        .header("Authorization", format!("GoogleLogin auth={auth}"))
        .send()
        .await?
        .error_for_status()
        .map_err(|_| AppError::code("freshrssLoginFailed"))?
        .text()
        .await?
        .trim()
        .to_string();
    Ok(Session {
        base: base.to_string(),
        auth,
        token,
    })
}

/// Log in with username + password and obtain a full session.
async fn login(http: &Client, base: &str, user: &str, pass: &str) -> AppResult<Session> {
    let auth = client_login(http, base, user, pass).await?;
    session_with_token(http, base, auth).await
}

#[derive(Deserialize)]
struct SubList {
    // FreshRSS can omit the field on an empty account; keep the historical
    // tolerance here. Only article/state collections drive destructive sweeps
    // and must be structurally required.
    #[serde(default)]
    subscriptions: Vec<Sub>,
}
#[derive(Deserialize)]
struct Sub {
    #[serde(default)]
    id: Option<String>,
    url: Option<String>,
    title: Option<String>,
    #[serde(default)]
    categories: Vec<SubCat>,
}
/// A GReader category ("label") a subscription belongs to. FreshRSS/Miniflux
/// folders surface here; we map the first named one onto a local folder.
#[derive(Deserialize)]
struct SubCat {
    #[serde(default)]
    id: String,
    #[serde(default)]
    label: Option<String>,
}
impl SubCat {
    /// Human folder name for this category. Prefer the explicit `label`,
    /// otherwise derive it from the `user/-/label/NAME` id. `None` for an
    /// unnamed category, so it is skipped rather than creating a blank folder.
    ///
    /// FreshRSS files every feed the user hasn't categorised under a built-in
    /// "Uncategorized" label. That isn't a real folder — mapping it onto a
    /// local one buries every top-level feed in a junk folder that doesn't
    /// match the server's own presentation — so it is treated as no folder.
    fn folder_name(&self) -> Option<String> {
        self.label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                self.id
                    .rsplit_once("/label/")
                    .map(|(_, n)| n.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .filter(|n| !n.eq_ignore_ascii_case("Uncategorized"))
    }
}

/// FreshRSS `stream/contents` envelope. `items` is deliberately required:
/// Miniflux's fallback handler answers unimplemented routes with a top-level
/// `[]`, and optional/defaulted collections must never turn that into a valid
/// empty stream (which would mark every local article read).
#[derive(Deserialize)]
struct Contents {
    items: Vec<Item>,
    // Present when the stream has more pages; fed back as `c=` to page on.
    continuation: Option<String>,
}
#[derive(Deserialize)]
struct Item {
    id: String,
    #[serde(default)]
    canonical: Vec<Href>,
    #[serde(default)]
    alternate: Vec<Href>,
}
#[derive(Deserialize)]
struct Href {
    href: String,
}

/// Miniflux `stream/items/ids` envelope. `itemRefs` is required for the same
/// reason `Contents::items` is.
#[derive(Deserialize)]
struct ItemIds {
    #[serde(rename = "itemRefs")]
    item_refs: Vec<ItemRef>,
    continuation: Option<String>,
}
#[derive(Deserialize)]
struct ItemRef {
    id: String,
}

/// Miniflux `stream/items/contents` envelope.
#[derive(Deserialize)]
struct MinifluxContents {
    items: Vec<MinifluxContentItem>,
}
#[derive(Deserialize)]
struct MinifluxContentItem {
    id: String,
    #[serde(default)]
    canonical: Vec<Href>,
    #[serde(default)]
    alternate: Vec<Href>,
    #[serde(default)]
    title: Option<String>,
    author: Option<String>,
    #[serde(default)]
    summary: Option<MinifluxText>,
    #[serde(default)]
    content: Option<MinifluxText>,
    #[serde(default)]
    enclosure: Vec<MinifluxEnclosure>,
    #[serde(default)]
    origin: Option<MinifluxOrigin>,
    published: Option<i64>,
    #[serde(rename = "timestampUsec", default)]
    timestamp_usec: Option<String>,
}
#[derive(Deserialize)]
struct MinifluxText {
    #[serde(default)]
    content: String,
}
#[derive(Deserialize)]
struct MinifluxEnclosure {
    url: String,
    #[serde(rename = "type", default)]
    mime_type: Option<String>,
}
#[derive(Deserialize)]
struct MinifluxOrigin {
    #[serde(rename = "streamId", default)]
    stream_id: Option<String>,
}

/// Stored GReader connection. We persist the long-lived auth token rather
/// than the password — a leaked token is revocable server-side and can't be
/// replayed against the user's other accounts. `legacy_pass` holds a
/// plaintext password from an older install, awaiting one-time migration.
struct Creds {
    url: String,
    user: String,
    auth: Option<String>,
    legacy_pass: Option<String>,
    provider: Provider,
}

/// Stored GReader credentials, if a server is configured. The setting keys
/// are still named `freshrss_*` for backwards compatibility with installs
/// that predate multi-provider support — the values are provider-agnostic.
async fn creds(db: &Db) -> AppResult<Option<Creds>> {
    let conn = db.lock().await;
    let url = db::get_setting(&conn, "freshrss_url")?.unwrap_or_default();
    let user = db::get_setting(&conn, "freshrss_user")?.unwrap_or_default();
    let nonempty = |k| db::get_setting(&conn, k).map(|v| v.filter(|s| !s.is_empty()));
    let auth = nonempty("freshrss_auth")?;
    let legacy_pass = nonempty("freshrss_pass")?;
    let provider = Provider::from_setting(
        db::get_setting(&conn, "freshrss_provider")?.as_deref(),
    );
    if url.trim().is_empty() || user.is_empty() || (auth.is_none() && legacy_pass.is_none()) {
        return Ok(None);
    }
    Ok(Some(Creds { url, user, auth, legacy_pass, provider }))
}

/// The configured GReader server URL and provider, or `None` when not
/// connected.
pub async fn connected_url(db: &Db) -> AppResult<Option<(String, String)>> {
    Ok(creds(db).await?.map(|c| (c.url, c.provider.as_str().to_string())))
}

/// Persist a verified connection, storing the auth token and never the
/// password (any legacy stored password is also cleared). `remote_id`s are
/// scoped to the server account that assigned them: switching accounts clears
/// them so an id from the old server can never match an unrelated article on
/// the new one. The next sync rebuilds the mapping by URL / item id.
async fn persist_session(
    db: &Db,
    url: &str,
    user: &str,
    auth: &str,
    provider: Provider,
) -> AppResult<()> {
    let conn = db.lock().await;
    let previous_url = db::get_setting(&conn, "freshrss_url")?.unwrap_or_default();
    let previous_user = db::get_setting(&conn, "freshrss_user")?.unwrap_or_default();
    let previous_provider = Provider::from_setting(
        db::get_setting(&conn, "freshrss_provider")?.as_deref(),
    );
    let previous_account = (!previous_url.trim().is_empty() && !previous_user.is_empty())
        .then(|| account_key(&previous_url, &previous_user, previous_provider));
    let next_account = account_key(url, user, provider);
    db::set_setting(&conn, "freshrss_url", url.trim())?;
    db::set_setting(&conn, "freshrss_user", user)?;
    db::set_setting(&conn, "freshrss_auth", auth)?;
    db::set_setting(&conn, "freshrss_pass", "")?;
    db::set_setting(&conn, "freshrss_provider", provider.as_str())?;
    // Switching accounts must not carry old ids into the new server or leave
    // stale links behind if the user switches back: drop both namespaces. A
    // plain token refresh of the same account keeps its links intact.
    if previous_account.as_deref() != Some(next_account.as_str()) {
        if let Some(account) = previous_account {
            db::clear_remote_links(&conn, &account)?;
        }
        db::clear_remote_links(&conn, &next_account)?;
    }
    Ok(())
}

/// Verify credentials against the server and, on success, persist them.
pub async fn connect(
    db: &Db,
    http: &Client,
    url: &str,
    user: &str,
    pass: &str,
    provider: Option<&str>,
) -> AppResult<()> {
    {
        let conn = db.lock().await;
        let rest_active: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM miniflux_rest_accounts WHERE enabled = 1)", [], |r| r.get::<_, i64>(0)).unwrap_or(0) != 0;
        if rest_active {
            return Err(AppError::code("restConflictLegacySync"));
        }
    }
    let provider = Provider::from_setting(provider);
    let base = greader_base(url, provider);
    let session = login(http, &base, user, pass).await?; // verifies credentials
    persist_session(db, url, user, &session.auth, provider).await
}

/// Forget the stored GReader credentials and the server-scoped article ids.
pub async fn disconnect(db: &Db) -> AppResult<()> {
    let conn = db.lock().await;
    let url = db::get_setting(&conn, "freshrss_url")?.unwrap_or_default();
    let user = db::get_setting(&conn, "freshrss_user")?.unwrap_or_default();
    let provider = Provider::from_setting(
        db::get_setting(&conn, "freshrss_provider")?.as_deref(),
    );
    if !url.trim().is_empty() && !user.is_empty() {
        db::clear_remote_links(&conn, &account_key(&url, &user, provider))?;
    }
    for key in [
        "freshrss_url",
        "freshrss_user",
        "freshrss_auth",
        "freshrss_pass",
        "freshrss_provider",
    ] {
        db::set_setting(&conn, key, "")?;
    }
    Ok(())
}

/// Run a full sync if a server is connected. Returns `true` when a sync
/// actually ran, so the caller can refresh the UI for the reconciled state.
pub async fn run_if_connected(db: &Db, http: &Client) -> AppResult<bool> {
    if creds(db).await?.is_some() {
        sync_now(db, http).await.map(|_| true)
    } else {
        Ok(false)
    }
}

/// Local feed URLs the server doesn't already carry, so each can be subscribed
/// remotely. Pure set difference, factored out of `sync_now` so the selection
/// is unit-testable without a live server.
fn feeds_to_push<'a>(
    local: &'a [String],
    server: &std::collections::HashSet<String>,
) -> Vec<&'a str> {
    local
        .iter()
        .filter(|u| !server.contains(*u))
        .map(String::as_str)
        .collect()
}

/// Decode a JSON response strictly, turning malformed / fallback payloads into
/// a sync-protocol error. The caller aborts before any state reconciliation.
async fn decode_json<T: DeserializeOwned>(resp: Response, what: &str) -> AppResult<T> {
    let resp = match resp.error_for_status() {
        Ok(resp) => resp,
        Err(e) => {
            log::warn!("sync: {what} request failed: {e}");
            return Err(AppError::Http(e));
        }
    };
    let bytes = resp.bytes().await?;
    serde_json::from_slice(&bytes).map_err(|e| {
        log::warn!("sync: invalid {what} response: {e}");
        AppError::code("syncInvalidResponse")
    })
}

/// Miniflux identifies the same entry as a decimal id in `stream/items/ids`
/// and as a long Google item id in `stream/items/contents`. Canonicalise both
/// (plus the bare/short hex forms accepted by `edit-tag`) to the decimal form
/// so the two responses can be matched and stored consistently.
fn normalize_miniflux_id(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    // Mirror Miniflux's `parseItemID`: a prefixed value or any 16-character
    // value is hexadecimal (even when every character is a decimal digit),
    // everything else is decimal; ids are positive 63-bit values.
    let value = if let Some(hex) = s.strip_prefix(MINIFLUX_LONG_ID_PREFIX) {
        if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        u64::from_str_radix(hex, 16).ok()?
    } else if s.len() == 16 {
        if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        u64::from_str_radix(s, 16).ok()?
    } else if s.bytes().all(|b| b.is_ascii_digit()) {
        s.parse::<u64>().ok()?
    } else {
        return None;
    };
    if value == 0 || value > i64::MAX as u64 {
        return None;
    }
    Some(value.to_string())
}

fn first_href(canonical: &[Href], alternate: &[Href]) -> Option<String> {
    canonical
        .iter()
        .chain(alternate.iter())
        .map(|h| h.href.trim())
        .find(|h| !h.is_empty())
        .map(str::to_string)
}

/// FreshRSS: fetch every item of a stream through `stream/contents/{stream}`,
/// following `continuation` pages. `xt`, when set, excludes a tag (e.g. read).
/// Any malformed response, repeated continuation or page-limit overflow is an
/// error — never a truncated set that could be used to overwrite local state.
async fn fetch_stream_items(
    session: &Session,
    http: &Client,
    stream: &str,
    xt: Option<&str>,
) -> AppResult<Vec<RemoteSyncItem>> {
    let path = format!("stream/contents/{stream}");
    let mut out = Vec::new();
    let mut cont: Option<String> = None;
    let mut seen_continuations: HashSet<String> = HashSet::new();
    for _ in 0..MAX_STREAM_PAGES {
        if let Some(c) = cont.as_deref() {
            if !seen_continuations.insert(c.to_string()) {
                log::warn!("sync: FreshRSS repeated continuation {c} for {stream}");
                return Err(AppError::code("syncInvalidResponse"));
            }
        }
        let mut params: Vec<(&str, &str)> = vec![("output", "json"), ("n", STREAM_PAGE_SIZE)];
        if let Some(xt) = xt {
            params.push(("xt", xt));
        }
        if let Some(c) = cont.as_deref() {
            params.push(("c", c));
        }
        let resp = session.get(http, &path).query(&params).send().await?;
        let page: Contents = decode_json(resp, "FreshRSS stream contents").await?;
        for item in page.items {
            let id = item.id.trim();
            if id.is_empty() {
                log::warn!("sync: FreshRSS item in {stream} has an empty id");
                return Err(AppError::code("syncInvalidResponse"));
            }
            out.push(RemoteSyncItem {
                id: id.to_string(),
                // An entry with no link can still match an existing remote-id
                // link; it just cannot establish a new URL mapping.
                url: first_href(&item.canonical, &item.alternate),
                feed_id: None,
                details: None,
            });
        }
        cont = page
            .continuation
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if cont.is_none() {
            return Ok(out);
        }
    }
    log::warn!("sync: FreshRSS pagination for {stream} exceeded {MAX_STREAM_PAGES} pages");
    Err(AppError::code("syncIncomplete"))
}

/// Miniflux step 1: list every item id of a stream through `stream/items/ids`.
/// The response is `{ "itemRefs": [{ "id": "123" }], "continuation": "1000" }`
/// where continuation is a numeric offset encoded as a JSON string.
async fn fetch_miniflux_ids(
    session: &Session,
    http: &Client,
    stream: &str,
    xt: Option<&str>,
) -> AppResult<Vec<String>> {
    let mut out = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut cont: Option<String> = None;
    let mut current_offset: u64 = 0;
    for _ in 0..MAX_STREAM_PAGES {
        let mut params: Vec<(&str, &str)> = vec![
            ("output", "json"),
            ("s", stream),
            ("n", STREAM_PAGE_SIZE),
        ];
        if let Some(xt) = xt {
            params.push(("xt", xt));
        }
        if let Some(c) = cont.as_deref() {
            params.push(("c", c));
        }
        let resp = session
            .get(http, "stream/items/ids")
            .query(&params)
            .send()
            .await?;
        let page: ItemIds = decode_json(resp, "Miniflux item ids").await?;
        for item_ref in page.item_refs {
            let Some(id) = normalize_miniflux_id(&item_ref.id) else {
                log::warn!("sync: Miniflux stream/items/ids returned invalid id {}", item_ref.id);
                return Err(AppError::code("syncInvalidResponse"));
            };
            if seen_ids.insert(id.clone()) {
                out.push(id);
            }
        }
        let next = match page.continuation.as_deref().map(str::trim) {
            None => None,
            Some(raw) => {
                let Ok(offset) = raw.parse::<u64>() else {
                    log::warn!("sync: Miniflux returned non-numeric continuation {raw:?} for {stream}");
                    return Err(AppError::code("syncInvalidResponse"));
                };
                if offset <= current_offset {
                    log::warn!("sync: Miniflux pagination for {stream} did not advance past offset {current_offset}");
                    return Err(AppError::code("syncInvalidResponse"));
                }
                Some((raw.to_string(), offset))
            }
        };
        match next {
            Some((next_cont, offset)) => {
                cont = Some(next_cont);
                current_offset = offset;
            }
            None => return Ok(out),
        }
    }
    log::warn!("sync: Miniflux pagination for {stream} exceeded {MAX_STREAM_PAGES} pages");
    Err(AppError::code("syncIncomplete"))
}

/// Miniflux step 2: resolve item details (canonical URL, title, content, origin
/// feed) for the requested decimal ids via `POST stream/items/contents`. The
/// response id is the long Google item id, canonicalised back to decimal for
/// matching against the requested batch.
async fn fetch_miniflux_contents(
    session: &Session,
    http: &Client,
    ids: &[String],
    remote_feed_ids: &HashMap<String, i64>,
) -> AppResult<HashMap<String, RemoteSyncItem>> {
    let mut out = HashMap::new();
    for chunk in ids.chunks(MINIFLUX_CONTENTS_BATCH) {
        let requested: HashSet<&str> = chunk.iter().map(String::as_str).collect();
        let mut form: Vec<(&str, &str)> = Vec::with_capacity(chunk.len() + 2);
        form.push(("output", "json"));
        form.push(("T", session.token.as_str()));
        for id in chunk {
            form.push(("i", id.as_str()));
        }
        let resp = session
            .post(http, "stream/items/contents")
            .form(&form)
            .send()
            .await?;
        let page: MinifluxContents = decode_json(resp, "Miniflux item contents").await?;
        for raw in page.items {
            let Some(id) = normalize_miniflux_id(&raw.id) else {
                log::warn!("sync: Miniflux stream/items/contents returned invalid id {}", raw.id);
                return Err(AppError::code("syncInvalidResponse"));
            };
            if !requested.contains(id.as_str()) {
                log::warn!("sync: Miniflux returned unrequested item {id}");
                return Err(AppError::code("syncInvalidResponse"));
            }
            if out.contains_key(&id) {
                log::warn!("sync: Miniflux returned duplicate item {id}");
                return Err(AppError::code("syncInvalidResponse"));
            }
            let item = miniflux_remote_item(id, raw, remote_feed_ids)?;
            out.insert(item.id.clone(), item);
        }
    }
    if let Some(missing) = ids.iter().find(|id| !out.contains_key(*id)) {
        log::warn!("sync: Miniflux stream/items/contents omitted requested item {missing}");
        return Err(AppError::code("syncIncomplete"));
    }
    Ok(out)
}

fn miniflux_published_at(published: Option<i64>, timestamp_usec: Option<&str>) -> Option<String> {
    let dt = published
        .filter(|s| *s > 0)
        .and_then(|s| chrono::DateTime::<chrono::Utc>::from_timestamp(s, 0))
        .or_else(|| {
            timestamp_usec
                .and_then(|s| s.trim().parse::<i64>().ok())
                .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_micros)
        })?;
    Some(parse::clamp_publish_date(dt).to_rfc3339())
}

fn miniflux_remote_item(
    id: String,
    raw: MinifluxContentItem,
    remote_feed_ids: &HashMap<String, i64>,
) -> AppResult<RemoteSyncItem> {
    let url = first_href(&raw.canonical, &raw.alternate);
    let title = raw
        .title
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| "(untitled)".into());
    let author = raw
        .author
        .map(|a| a.trim().to_string())
        .filter(|a| !a.is_empty());
    let summary_text = raw
        .summary
        .as_ref()
        .map(|s| sanitize::html_to_text(&s.content))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let raw_html = raw
        .content
        .as_ref()
        .map(|c| c.content.clone())
        .filter(|c| !c.trim().is_empty())
        .or_else(|| raw.summary.as_ref().map(|s| s.content.clone()))
        .unwrap_or_default();
    let body_text = if raw_html.trim().is_empty() {
        String::new()
    } else {
        sanitize::html_to_text(&raw_html)
    };
    let content_html = if raw_html.trim().is_empty() {
        None
    } else {
        Some(sanitize::sanitize(&raw_html, url.as_deref()))
    };
    let image_url = content_html.as_deref().and_then(sanitize::first_image);
    let enclosures: Vec<Enclosure> = raw
        .enclosure
        .into_iter()
        .filter_map(|e| {
            let url = e.url.trim().to_string();
            if url.is_empty() {
                return None;
            }
            Some(Enclosure {
                url,
                mime_type: e.mime_type.filter(|m| !m.trim().is_empty()),
                length: None,
            })
        })
        .collect();
    let feed_id = raw
        .origin
        .as_ref()
        .and_then(|o| o.stream_id.as_deref())
        .and_then(|stream| remote_feed_ids.get(stream).copied());
    let published_at = miniflux_published_at(raw.published, raw.timestamp_usec.as_deref());
    Ok(RemoteSyncItem {
        id,
        url,
        feed_id,
        details: Some(RemoteArticleDetails {
            title,
            author,
            summary: summary_text,
            content_html,
            body_text,
            image_url,
            published_at,
            enclosures,
        }),
    })
}

/// Miniflux: fetch the complete unread reading-list and starred id sets, then
/// resolve their contents in batches. The ids themselves are authoritative for
/// membership; contents supply URLs for local matching and the fields needed
/// to import historical starred items that are no longer in the raw feed.
async fn fetch_miniflux_state(
    session: &Session,
    http: &Client,
    remote_feed_ids: &HashMap<String, i64>,
) -> AppResult<(Vec<RemoteSyncItem>, Vec<RemoteSyncItem>)> {
    let unread_ids = fetch_miniflux_ids(session, http, READING_LIST, Some(READ_TAG)).await?;
    let starred_ids = fetch_miniflux_ids(session, http, STARRED_TAG, None).await?;
    let mut unique_ids = Vec::new();
    let mut seen = HashSet::new();
    for id in unread_ids.iter().chain(starred_ids.iter()) {
        if seen.insert(id.clone()) {
            unique_ids.push(id.clone());
        }
    }
    let contents = fetch_miniflux_contents(session, http, &unique_ids, remote_feed_ids).await?;
    let with_contents = |ids: Vec<String>| -> Vec<RemoteSyncItem> {
        ids.into_iter()
            .map(|id| {
                contents.get(&id).cloned().unwrap_or_else(|| RemoteSyncItem {
                    id,
                    url: None,
                    feed_id: None,
                    details: None,
                })
            })
            .collect()
    };
    Ok((with_contents(unread_ids), with_contents(starred_ids)))
}

/// Push queued changes, then pull subscriptions and read/starred state.
/// Returns the number of local articles whose state was reconciled plus any
/// historical starred articles imported from the server.
pub async fn sync_now(db: &Db, http: &Client) -> AppResult<usize> {
    // Cross-provider backend guard: while an enabled REST account exists, the
    // legacy GReader path must not perform network sync. Offline reading and
    // existing queued data are untouched.
    {
        let conn = db.lock().await;
        let rest_active: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM miniflux_rest_accounts WHERE enabled = 1)", [], |r| r.get::<_, i64>(0)).unwrap_or(0) != 0;
        if rest_active {
            return Err(AppError::code("restConflictLegacySync"));
        }
    }
    let creds = creds(db)
        .await?
        .ok_or_else(|| AppError::code("freshrssNotConnected"))?;
    let base = greader_base(&creds.url, creds.provider);
    let session = match &creds.auth {
        Some(auth) => session_with_token(http, &base, auth.clone()).await?,
        None => {
            // Legacy install: exchange the plaintext password for a token,
            // then migrate so the password is no longer kept on disk.
            let pass = creds.legacy_pass.as_deref().unwrap_or_default();
            let session = login(http, &base, &creds.user, pass).await?;
            persist_session(db, &creds.url, &creds.user, &session.auth, creds.provider).await?;
            session
        }
    };

    // 1 ── push: flush queued local read/starred changes. `take_sync_queue`
    // removes the rows up front, so any push that fails must be re-queued —
    // otherwise a network blip silently drops the user's change forever.
    let queue = {
        let conn = db.lock().await;
        let account = account_key(&creds.url, &creds.user, creds.provider);
        db::take_sync_queue(&conn, &account)?
    };
    let mut failed: Vec<db::SyncEntry> = Vec::new();
    for entry in queue {
        let tag = if entry.field == "starred" {
            STARRED_TAG
        } else {
            READ_TAG
        };
        let action = if entry.value { "a" } else { "r" };
        let pushed = session
            .post(http, "edit-tag")
            .form(&[
                ("i", entry.remote_id.as_str()),
                (action, tag),
                ("T", session.token.as_str()),
            ])
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .is_ok();
        if !pushed {
            failed.push(entry);
        }
    }
    if !failed.is_empty() {
        log::warn!("sync: {} change(s) failed to push, re-queued", failed.len());
        let conn = db.lock().await;
        for entry in &failed {
            let _ = db::requeue_sync(&conn, entry.article_id, &entry.field, entry.value);
        }
    }

    // 2 ── pull subscriptions: subscribe locally to any feed we don't have,
    // and remember each server stream id -> local feed mapping (Miniflux's
    // item contents attribute entries to `origin.streamId`, e.g. feed/42).
    let subs: SubList = session
        .get(http, "subscription/list?output=json")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let server_urls: HashSet<String> = subs
        .subscriptions
        .iter()
        .filter_map(|s| s.url.clone())
        .filter(|u| !u.is_empty())
        .collect();
    let mut remote_feed_ids: HashMap<String, i64> = HashMap::new();
    {
        let conn = db.lock().await;
        for sub in subs.subscriptions {
            let Sub { id: remote_stream_id, url, title, categories } = sub;
            // Resolve the server-side folder (GReader "label") before moving
            // `url`, mapping it onto a local folder by name.
            let folder_id = categories
                .iter()
                .find_map(SubCat::folder_name)
                .map(|name| db::folder_id_by_name(&conn, &name))
                .transpose()?;
            let Some(feed_url) = url.filter(|u| !u.is_empty()) else {
                continue;
            };
            let local_id = match db::find_feed_by_url(&conn, &feed_url)? {
                None => {
                    let title = title.unwrap_or_else(|| feed_url.clone());
                    let st = parse::detect_source_type(&feed_url);
                    db::insert_feed(&conn, &feed_url, None, &title, None, st, folder_id)?
                }
                // Reconcile the folder for a feed we already track, but only
                // when it isn't filed locally yet — don't yank a feed the user
                // has organised by hand back into the server's folder.
                Some(id) => {
                    if let Some(folder_id) = folder_id {
                        if db::feed_folder_id(&conn, id)?.is_none() {
                            db::move_feed(&conn, id, Some(folder_id))?;
                        }
                    }
                    id
                }
            };
            if let Some(stream_id) = remote_stream_id.filter(|s| !s.trim().is_empty()) {
                remote_feed_ids.insert(stream_id, local_id);
            }
        }
    }

    // 2b ── push subscriptions: subscribe the server to any local feed it
    // doesn't have yet, so adding a feed in the app propagates to the server
    // instead of leaving the two sides to drift. Best-effort and idempotent —
    // re-subscribing a feed the server already has is a no-op there.
    let local_feeds = {
        let conn = db.lock().await;
        db::feed_urls_for_sync(&conn)?
    };
    for url in feeds_to_push(&local_feeds, &server_urls) {
        let stream = format!("feed/{url}");
        let pushed = session
            .post(http, "subscription/edit")
            .form(&[
                ("ac", "subscribe"),
                ("s", stream.as_str()),
                ("T", session.token.as_str()),
            ])
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .is_ok();
        if !pushed {
            log::warn!("sync: failed to subscribe server to {url}");
        }
    }

    // 3 ── reconcile read/starred state, treating the server as the source of
    // truth. Fetch both complete sets first; any HTTP / protocol / pagination
    // failure aborts here, before the database is touched, so an unimplemented
    // endpoint (Miniflux answers `[]`) can never mark the local library read.
    let (unread, starred) = match creds.provider {
        Provider::FreshRss => {
            let unread = fetch_stream_items(&session, http, READING_LIST, Some(READ_TAG)).await?;
            let starred = fetch_stream_items(&session, http, STARRED_TAG, None).await?;
            (unread, starred)
        }
        Provider::Miniflux => {
            fetch_miniflux_state(&session, http, &remote_feed_ids).await?
        }
    };

    let (reconciled, imported) = {
        let conn = db.lock().await;
        // Scope the sweep and URL/id matching to feeds the server knows about,
        // so a local-only feed not yet mirrored server-side isn't touched.
        let server_feed_ids = db::feed_ids_by_urls(&conn, &server_urls)?;
        let account = account_key(&creds.url, &creds.user, creds.provider);
        db::apply_remote_sync_state(&conn, &server_feed_ids, &account, &unread, &starred)?
    };
    if imported > 0 {
        log::info!("sync: imported {imported} historical starred article(s)");
    }
    Ok(reconciled + imported)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cat(id: &str, label: Option<&str>) -> SubCat {
        SubCat {
            id: id.to_string(),
            label: label.map(str::to_string),
        }
    }

    #[test]
    fn folder_name_prefers_label() {
        assert_eq!(
            cat("user/-/label/Tech", Some("Tech")).folder_name().as_deref(),
            Some("Tech")
        );
    }

    #[test]
    fn folder_name_falls_back_to_label_id() {
        // Some servers omit the human label; derive it from the id instead.
        assert_eq!(
            cat("user/-/label/科技", None).folder_name().as_deref(),
            Some("科技")
        );
    }

    #[test]
    fn folder_name_skips_unnamed_categories() {
        // A state tag (not a label) or a blank label is not a folder.
        assert_eq!(cat("user/-/state/com.google/read", None).folder_name(), None);
        assert_eq!(cat("", Some("   ")).folder_name(), None);
    }

    #[test]
    fn folder_name_skips_freshrss_uncategorized() {
        // FreshRSS's built-in "Uncategorized" label is not a real folder, by
        // either label or id, and regardless of case.
        assert_eq!(
            cat("user/-/label/Uncategorized", Some("Uncategorized")).folder_name(),
            None
        );
        assert_eq!(cat("user/-/label/uncategorized", None).folder_name(), None);
    }

    #[test]
    fn feeds_to_push_selects_only_local_only_feeds() {
        let local = vec![
            "https://a.example/feed".to_string(),
            "https://b.example/feed".to_string(),
            "https://c.example/feed".to_string(),
        ];
        let server: std::collections::HashSet<String> =
            ["https://b.example/feed".to_string()].into_iter().collect();
        assert_eq!(
            feeds_to_push(&local, &server),
            vec!["https://a.example/feed", "https://c.example/feed"]
        );
    }

    #[test]
    fn feeds_to_push_empty_when_server_has_everything() {
        let local = vec!["https://a.example/feed".to_string()];
        let server: std::collections::HashSet<String> =
            ["https://a.example/feed".to_string()].into_iter().collect();
        assert!(feeds_to_push(&local, &server).is_empty());
    }

    // ── Miniflux protocol / response validation ────────────────────────

    #[test]
    fn normalize_miniflux_id_accepts_decimal_and_long_google_form() {
        assert_eq!(normalize_miniflux_id("12345").as_deref(), Some("12345"));
        assert_eq!(
            normalize_miniflux_id("tag:google.com,2005:reader/item/00000000148b9369").as_deref(),
            Some("344691561")
        );
        // Short/bare hex forms accepted by Miniflux's edit-tag.
        assert_eq!(normalize_miniflux_id("0000000000003039").as_deref(), Some("12345"));
        assert_eq!(
            normalize_miniflux_id("1234567890123456").as_deref(),
            Some("1311768467284833366")
        );
        assert_eq!(normalize_miniflux_id("0").as_deref(), None);
        assert_eq!(normalize_miniflux_id("2f2").as_deref(), None);
        assert_eq!(normalize_miniflux_id("not-an-id").as_deref(), None);
        assert_eq!(normalize_miniflux_id("  ").as_deref(), None);
    }

    #[test]
    fn fallback_empty_array_is_not_a_valid_stream_response() {
        // Miniflux's fallbackHandler returns HTTP 200 `[]` for unimplemented
        // endpoints. It must fail deserialisation instead of becoming an empty
        // stream that reconciliation would treat as "nothing is unread".
        assert!(serde_json::from_str::<Contents>("[]").is_err());
        assert!(serde_json::from_str::<ItemIds>("[]").is_err());
        assert!(serde_json::from_str::<MinifluxContents>("[]").is_err());
    }

    #[test]
    fn missing_items_field_is_rejected_but_explicit_empty_items_is_valid() {
        assert!(serde_json::from_str::<Contents>("{}").is_err());
        assert!(serde_json::from_str::<ItemIds>("{}").is_err());
        assert!(serde_json::from_str::<MinifluxContents>("{}").is_err());
        assert!(serde_json::from_str::<Contents>(r#"{"items":[]}"#).unwrap().items.is_empty());
        assert!(serde_json::from_str::<ItemIds>(r#"{"itemRefs":[]}"#).unwrap().item_refs.is_empty());
        assert!(serde_json::from_str::<MinifluxContents>(r#"{"items":[]}"#).unwrap().items.is_empty());
    }

    #[test]
    fn miniflux_ids_response_parses_continuation_string() {
        let page: ItemIds = serde_json::from_str(
            r#"{"itemRefs":[{"id":"12345"},{"id":"12346"}],"continuation":"1000"}"#,
        )
        .unwrap();
        assert_eq!(page.item_refs.len(), 2);
        assert_eq!(page.continuation.as_deref(), Some("1000"));
    }

    #[test]
    fn miniflux_item_maps_origin_feed_and_normalises_fields() {
        let raw: MinifluxContentItem = serde_json::from_str(
            r#"{
                "id":"tag:google.com,2005:reader/item/0000000000003039",
                "title":" Example entry ",
                "author":" Author ",
                "published":1710000000,
                "canonical":[{"href":"https://example.org/post"}],
                "content":{"content":"<p>Hello <b>world</b></p>"},
                "origin":{"streamId":"feed/42","title":"Example Feed"},
                "enclosure":[{"url":"https://example.org/a.mp3","type":"audio/mpeg"}]
            }"#,
        )
        .unwrap();
        let feeds: HashMap<String, i64> = [("feed/42".to_string(), 7)].into_iter().collect();
        let item = miniflux_remote_item("12345".into(), raw, &feeds).unwrap();
        assert_eq!(item.id, "12345");
        assert_eq!(item.url.as_deref(), Some("https://example.org/post"));
        assert_eq!(item.feed_id, Some(7));
        let details = item.details.unwrap();
        assert_eq!(details.title, "Example entry");
        assert_eq!(details.author.as_deref(), Some("Author"));
        assert!(details.body_text.contains("Hello world"));
        assert_eq!(details.enclosures.len(), 1);
        assert_eq!(details.enclosures[0].mime_type.as_deref(), Some("audio/mpeg"));
        assert!(details.published_at.is_some());
    }
}
