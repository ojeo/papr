//! Miniflux REST (`/v1/*`) native provider: independent protocol client,
//! identity/secret handling, and shared types.

use crate::error::{AppError, AppResult};
use crate::sanitize;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, RETRY_AFTER};
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::time::Duration;

pub mod accounts;
pub mod repository;
pub mod service;
pub mod states;
pub mod sync;
pub mod temp_extract;

pub use accounts::*;
pub use repository::*;
pub use sync::*;
pub use temp_extract::*;

pub const MIN_ADVISORY_VERSION: (u32, u32, u32) = (2, 3, 2);
pub const BASELINE_VERSION: (u32, u32, u32) = (2, 3, 6);

/// A classified REST failure. The classification decides whether an Outbox
/// attempt is a definite rejection, a retryable failure, or an unknown result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiErrorKind {
    Unauthorized,
    Forbidden,
    NotFound,
    BadRequest,
    Conflict,
    RateLimited,
    Server,
    Timeout,
    Transport,
    Protocol,
    TooLarge,
    UnsupportedVersion,
    BlockedTarget,
}

#[derive(Debug, Clone)]
pub struct ApiError {
    pub kind: ApiErrorKind,
    pub status: Option<u16>,
    pub retry_after_secs: Option<u64>,
    pub detail: String,
}

impl ApiError {
    pub fn new(kind: ApiErrorKind, detail: impl Into<String>) -> Self {
        Self { kind, status: None, retry_after_secs: None, detail: detail.into() }
    }
    /// Whether a write that ended with this error may still have been applied
    /// remotely (only then is the Outbox allowed to retry the same value).
    pub fn write_outcome_unknown(&self) -> bool {
        matches!(
            self.kind,
            ApiErrorKind::Timeout | ApiErrorKind::Transport | ApiErrorKind::Server | ApiErrorKind::RateLimited
        )
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "miniflux rest {:?}: {}", self.kind, redact_secrets(&self.detail))
    }
}
impl std::error::Error for ApiError {}

impl From<ApiError> for AppError {
    fn from(e: ApiError) -> Self {
        let code = match e.kind {
            ApiErrorKind::Unauthorized => "restUnauthorized",
            ApiErrorKind::Forbidden => "restForbidden",
            ApiErrorKind::NotFound => "restNotFound",
            ApiErrorKind::BadRequest => "restBadRequest",
            ApiErrorKind::Conflict => "restConflict",
            ApiErrorKind::RateLimited => "restRateLimited",
            ApiErrorKind::Server => "restServerError",
            ApiErrorKind::Timeout => "restTimeout",
            ApiErrorKind::Transport => "network",
            ApiErrorKind::Protocol => "restProtocol",
            ApiErrorKind::TooLarge => "restTooLarge",
            ApiErrorKind::UnsupportedVersion => "restUnsupportedVersion",
            ApiErrorKind::BlockedTarget => "restBlockedTarget",
        };
        let mut message = format!("{code}: {}", redact_secrets(&e.detail));
        if let Some(secs) = e.retry_after_secs {
            message.push_str(&format!(" retry_after={secs}"));
        }
        AppError::Other(message)
    }
}

/// Strip anything token-shaped from an error or log line before persisting it.
pub fn redact_secrets(input: &str) -> String {
    let mut out = String::with_capacity(input.len().min(512));
    let mut redact_next = false;
    for word in input.split_whitespace() {
        if out.len() > 400 { out.push_str("…"); break; }
        if !out.is_empty() { out.push(' '); }
        let lower = word.to_ascii_lowercase();
        let marker = lower.contains("x-auth-token") || lower.contains("token=") || lower.contains("authorization:") || lower.starts_with("bearer") || lower.starts_with("token:");
        if marker || redact_next {
            out.push_str("[redacted]");
            // `Authorization: Bearer <value>`: do not leak the next word.
            redact_next = lower.ends_with("authorization:") || lower.ends_with("token:") || lower == "bearer" || lower == "token";
        } else {
            redact_next = false;
            let cleaned: String = word.chars().filter(|c| !c.is_control()).take(120).collect();
            out.push_str(&cleaned);
        }
    }
    out
}

/// Normalise a user-entered Miniflux base URL: keep a deployment sub-path,
/// drop trailing slashes, reject embedded credentials/query/fragment.
pub fn normalize_base_url(raw: &str) -> AppResult<String> {
    let parsed = url::Url::parse(raw.trim()).map_err(|_| AppError::code("restInvalidUrl"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(AppError::code("restInvalidUrl"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(AppError::code("restInvalidUrl"));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(AppError::code("restInvalidUrl"));
    }
    let path = parsed.path().trim_end_matches('/');
    Ok(format!("{}://{}{}", parsed.scheme(), parsed.authority(), path))
}

/// Join an API path onto a base URL without losing its sub-path.
pub fn api_url(base_url: &str, path: &str) -> String {
    format!("{}/{}", base_url.trim_end_matches('/'), path.trim_start_matches('/'))
}

#[derive(Debug, Clone, Deserialize)]
pub struct MeDto {
    pub id: i64,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub is_admin: bool,
    #[serde(default)]
    pub timezone: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct VersionDto {
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub commit: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CategoryDto {
    pub id: i64,
    pub title: String,
    #[serde(default)]
    pub hide_globally: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FeedDto {
    pub id: i64,
    pub title: String,
    #[serde(default)]
    pub feed_url: String,
    #[serde(default)]
    pub site_url: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub category: Option<CategoryDto>,
    #[serde(default)]
    pub checked_at: Option<String>,
    #[serde(default)]
    pub parsing_error_message: Option<String>,
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EnclosureDto {
    pub id: i64,
    pub url: String,
    #[serde(default)]
    pub mime_type: Option<String>,
    #[serde(default)]
    pub size: Option<i64>,
    #[serde(default)]
    pub media_progression: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EntryDto {
    pub id: i64,
    pub feed_id: i64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub starred: bool,
    #[serde(default)]
    pub published_at: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub changed_at: Option<String>,
    #[serde(default)]
    pub comments_url: Option<String>,
    #[serde(default)]
    pub reading_time: Option<i64>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub share_code: Option<String>,
    #[serde(default)]
    pub hash: Option<String>,
    #[serde(default)]
    pub enclosures: Vec<EnclosureDto>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EntriesPage {
    #[serde(default)]
    pub total: i64,
    pub entries: Vec<EntryDto>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IdsPage {
    #[serde(default)]
    pub total: i64,
    pub entry_ids: Vec<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct EntryFilters {
    /// Optional `feed_id` filter (supported by `/v1/entries` and 2.3.6
    /// `/v1/entries/ids`). Used by scoped feed refresh so a single source does
    /// not scan every entry in the account.
    pub feed_id: Option<i64>,
    pub read: Option<bool>,
    /// Explicit single Miniflux status ("read" or "unread"). Needed for
    /// legacy `/v1/entries/ids` which accepts only one status parameter and
    /// ignores the read/starred multi-status convenience used elsewhere.
    pub only_status: Option<String>,
    pub starred: Option<bool>,
    pub after_entry_id: Option<i64>,
    pub before_entry_id: Option<i64>,
    pub changed_after: Option<i64>,
    pub changed_before: Option<i64>,
    pub direction_asc: bool,
    pub limit: i64,
    pub offset: Option<i64>,
}

impl EntryFilters {
    fn query(&self, ids_endpoint: bool) -> Vec<(String, String)> {
        let mut q: Vec<(String, String)> = Vec::new();
        let mut put = |k: &str, v: String| q.push((k.to_string(), v));
        if let Some(fid) = self.feed_id { put("feed_id", fid.to_string()); }
        // Visible scope: explicitly request both statuses, never globally_visible.
        if let Some(status) = &self.only_status {
            put("status", status.clone());
        } else {
            match self.read {
                Some(true) => { put("status", "read".into()); put("status", "unread".into()); }
                Some(false) => { put("status", "unread".into()); }
                None => { put("status", "read".into()); put("status", "unread".into()); }
            }
        }
        if let Some(v) = self.starred { put("starred", v.to_string()); }
        if let Some(v) = self.after_entry_id { put("after_entry_id", v.to_string()); }
        if let Some(v) = self.before_entry_id { put("before_entry_id", v.to_string()); }
        if let Some(v) = self.changed_after { put("changed_after", v.to_string()); }
        if let Some(v) = self.changed_before { put("changed_before", v.to_string()); }
        if !ids_endpoint {
            put("order", "id".into());
        }
        put("direction", if self.direction_asc { "asc".into() } else { "desc".into() });
        if self.limit > 0 { put("limit", self.limit.to_string()); }
        if let Some(v) = self.offset.filter(|v| *v > 0) { put("offset", v.to_string()); }
        q
    }
}

/// Build a reqwest client for REST API calls. Redirects are disabled so the
/// `X-Auth-Token` header can never be replayed to another host.
pub fn build_api_http_client(timeout_secs: u64, proxy: &str) -> Client {
    let mut builder = Client::builder()
        .user_agent(concat!("papr/", env!("CARGO_PKG_VERSION"), " (miniflux-rest)"))
        .timeout(Duration::from_secs(timeout_secs.clamp(5, 120)))
        .connect_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none());
    match proxy {
        "system" | "" => {}
        "none" => builder = builder.no_proxy(),
        custom => {
            if let Ok(p) = reqwest::Proxy::all(custom) { builder = builder.proxy(p); }
        }
    }
    builder.build().expect("failed to build REST HTTP client")
}

/// Opaque authenticated API client for one account. The token is never logged
/// and never leaves this module except as the `X-Auth-Token` header.
pub struct RestApi {
    http: Client,
    base_url: String,
    token: String,
    max_response_bytes: usize,
}

impl std::fmt::Debug for RestApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestApi").field("base_url", &self.base_url).finish_non_exhaustive()
    }
}

impl RestApi {
    pub fn new(http: Client, base_url: &str, token: String) -> Self {
        Self { http, base_url: base_url.trim_end_matches('/').to_string(), token, max_response_bytes: 32 * 1024 * 1024 }
    }

    fn request(&self, method: Method, path: &str, query: &[(String, String)]) -> RequestBuilder {
        let url = api_url(&self.base_url, path);
        let req = self.http.request(method, &url);
        let req = if query.is_empty() { req } else { req.query(query) };
        let mut headers = HeaderMap::new();
        headers.insert("Accept", HeaderValue::from_static("application/json"));
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", self.token)) {
            let _ = v;
        }
        if let Ok(v) = HeaderValue::from_str(&self.token) {
            headers.insert("X-Auth-Token", v);
        }
        headers.remove(AUTHORIZATION);
        req.headers(headers)
    }

    async fn send_json<T: DeserializeOwned>(&self, req: RequestBuilder) -> Result<T, ApiError> {
        let mut resp = req.send().await.map_err(classify_transport)?;
        let status = resp.status();
        let retry_after = resp.headers().get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse::<u64>().ok());
        if !status.is_success() {
            let mut detail = String::new();
            while let Ok(Some(chunk)) = resp.chunk().await {
                if detail.len() + chunk.len() > 2048 { break; }
                detail.push_str(&String::from_utf8_lossy(&chunk));
            }
            return Err(classify_status(status, &detail, retry_after));
        }
        let mut body: Vec<u8> = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(classify_transport)? {
            if body.len() + chunk.len() > self.max_response_bytes {
                return Err(ApiError { kind: ApiErrorKind::TooLarge, status: Some(status.as_u16()), retry_after_secs: None, detail: "response exceeds size limit".into() });
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice::<T>(&body).map_err(|e| ApiError {
            kind: ApiErrorKind::Protocol,
            status: Some(status.as_u16()),
            retry_after_secs: None,
            detail: format!("invalid JSON payload: {e}"),
        })
    }

    async fn send_empty(&self, req: RequestBuilder) -> Result<(), ApiError> {
        let resp = req.send().await.map_err(classify_transport)?;
        let status = resp.status();
        if status.is_success() { return Ok(()); }
        let retry_after = resp.headers().get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse::<u64>().ok());
        let detail = resp.text().await.unwrap_or_default();
        Err(classify_status(status, &detail, retry_after))
    }

    pub async fn me(&self) -> Result<MeDto, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/me", &[])).await
    }
    pub async fn version(&self) -> Result<VersionDto, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/version", &[])).await
    }
    pub async fn categories(&self) -> Result<Vec<CategoryDto>, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/categories", &[])).await
    }
    pub async fn feeds(&self) -> Result<Vec<FeedDto>, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/feeds", &[])).await
    }
    pub async fn entries(&self, filters: &EntryFilters) -> Result<EntriesPage, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/entries", &filters.query(false))).await
    }
    pub async fn entry(&self, id: i64) -> Result<EntryDto, ApiError> {
        self.send_json(self.request(Method::GET, &format!("/v1/entries/{id}"), &[])).await
    }
    pub async fn entry_ids(&self, filters: &EntryFilters) -> Result<IdsPage, ApiError> {
        self.send_json(self.request(Method::GET, "/v1/entries/ids", &filters.query(true))).await
    }
    /// Absolute status/starred update. Never uses toggle/bookmark.
    pub async fn update_entries(&self, entry_ids: &[i64], status: Option<&str>, starred: Option<bool>) -> Result<(), ApiError> {
        if entry_ids.is_empty() { return Err(ApiError::new(ApiErrorKind::BadRequest, "empty entry_ids")); }
        if status.is_none() && starred.is_none() { return Err(ApiError::new(ApiErrorKind::BadRequest, "no fields to update")); }
        let mut body = serde_json::Map::new();
        body.insert("entry_ids".into(), serde_json::json!(entry_ids));
        if let Some(s) = status { body.insert("status".into(), serde_json::json!(s)); }
        if let Some(v) = starred { body.insert("starred".into(), serde_json::json!(v)); }
        let req = self.request(Method::PUT, "/v1/entries", &[]).json(&serde_json::Value::Object(body));
        self.send_empty(req).await
    }
    pub async fn refresh_feed(&self, feed_id: i64) -> Result<(), ApiError> {
        self.send_empty(self.request(Method::PUT, &format!("/v1/feeds/{feed_id}/refresh"), &[])).await
    }
    /// Explicit user-requested server-side full-text update. Follow with GET.
    pub async fn fetch_content_update(&self, entry_id: i64) -> Result<(), ApiError> {
        let query = vec![("update_content".to_string(), "true".to_string())];
        self.send_empty(self.request(Method::GET, &format!("/v1/entries/{entry_id}/fetch-content"), &query)).await
    }
}

fn classify_transport(e: reqwest::Error) -> ApiError {
    let kind = if e.is_timeout() { ApiErrorKind::Timeout } else { ApiErrorKind::Transport };
    ApiError::new(kind, e.to_string())
}

fn classify_status(status: StatusCode, detail: &str, retry_after: Option<u64>) -> ApiError {
    let kind = match status.as_u16() {
        400 | 422 => ApiErrorKind::BadRequest,
        401 => ApiErrorKind::Unauthorized,
        403 => ApiErrorKind::Forbidden,
        404 => ApiErrorKind::NotFound,
        409 => ApiErrorKind::Conflict,
        429 => ApiErrorKind::RateLimited,
        300..=399 => ApiErrorKind::BlockedTarget,
        500..=599 => ApiErrorKind::Server,
        _ => ApiErrorKind::Protocol,
    };
    ApiError { kind, status: Some(status.as_u16()), retry_after_secs: retry_after, detail: detail.chars().take(500).collect() }
}

/// Parse a semantic version prefix `major.minor.patch` from `/v1/version`.
pub fn parse_version(raw: &str) -> Option<(u32, u32, u32)> {
    let core = raw.trim().trim_start_matches('v').split(['-', '+', ' ']).next()?;
    let mut it = core.split('.');
    let major = it.next()?.parse().ok()?;
    let minor = it.next()?.parse().ok()?;
    let patch = it.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

// ───────────────────── secure client-side temporary extraction ─────────────────────

#[derive(Debug, Clone, Default)]
pub struct TempFetchPolicy {
    /// Extra explicitly user-approved hosts (exact host or `.domain` suffix).
    /// Loopback/private targets remain disallowed unless explicitly listed.
    pub allowed_private_hosts: Vec<String>,
}

pub fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_broadcast()
                || v4.is_unspecified() || v4.is_multicast() || v4.is_documentation()
                || (o[0] == 100 && (o[1] & 0xc0) == 64) // CGNAT 100.64/10
                || (o[0] == 192 && o[1] == 0 && (o[2] == 0 || o[2] == 2))
                || (o[0] == 198 && (o[1] & 0xfe) == 18) // benchmarking
                || o[0] >= 240
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() { return is_disallowed_ip(IpAddr::V4(v4)); }
            let s = v6.segments();
            v6.is_loopback() || v6.is_unspecified() || v6.is_multicast()
                || (s[0] & 0xfe00) == 0xfc00 // unique local
                || (s[0] & 0xffc0) == 0xfe80 // link-local
                || (s[0] & 0xffc0) == 0xfec0 // site-local
                || (s[0] == 0x2001 && s[1] == 0x0db8) // documentation
                || (s[0] == 0x64 && s[1] == 0xff9b) // NAT64
        }
    }
}

pub fn host_allowed(host: &str, policy: &TempFetchPolicy) -> bool {
    let h = host.trim_matches(['[', ']']).to_ascii_lowercase();
    policy.allowed_private_hosts.iter().any(|p| {
        let p = p.trim().to_ascii_lowercase();
        p == h || (p.starts_with('.') && h.ends_with(&p))
    })
}

/// Separate HTTP client for page fetching: no Miniflux API token, bounded
/// redirects/size/time. Address validation runs in `validate_fetch_url` and in
/// the resolver used by callers that need IP-pinned checks.
async fn validate_fetch_url(url: &url::Url, policy: &TempFetchPolicy) -> Result<(), ApiError> {
    if !matches!(url.scheme(), "http" | "https") { return Err(ApiError::new(ApiErrorKind::BlockedTarget, "only http(s) URLs may be fetched")); }
    if !url.username().is_empty() || url.password().is_some() { return Err(ApiError::new(ApiErrorKind::BlockedTarget, "URLs with embedded credentials are not fetched")); }
    let host = url.host_str().ok_or_else(|| ApiError::new(ApiErrorKind::BlockedTarget, "missing host"))?;
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        if is_disallowed_ip(ip) && !host_allowed(host, policy) {
            return Err(ApiError::new(ApiErrorKind::BlockedTarget, "target is a private/loopback address"));
        }
        return Ok(());
    }
    let host_owned = host.to_string();
    let addrs = tokio::net::lookup_host((host_owned.as_str(), url.port_or_known_default().unwrap_or(443))).await
        .map_err(|e| ApiError::new(ApiErrorKind::BlockedTarget, format!("DNS resolution failed: {e}")))?;
    let mut any = false;
    for addr in addrs {
        any = true;
        if is_disallowed_ip(addr.ip()) && !host_allowed(&host_owned, policy) {
            return Err(ApiError::new(ApiErrorKind::BlockedTarget, "target resolves to a private/loopback address"));
        }
    }
    if !any { return Err(ApiError::new(ApiErrorKind::BlockedTarget, "target resolved to no addresses")); }
    Ok(())
}

/// Fetch a page for temporary, in-memory-only client-side extraction.
/// Uses a clean request context: no Miniflux token, cookies, or source
/// credentials. Redirects are followed manually with re-validation of every
/// hop. Response bytes are capped.
pub async fn fetch_page_for_temp_extraction(raw_url: &str, policy: &TempFetchPolicy) -> Result<(String, String), ApiError> {
    const MAX_BYTES: usize = 8 * 1024 * 1024;
    const MAX_REDIRECTS: usize = 5;
    let mut current = url::Url::parse(raw_url).map_err(|_| ApiError::new(ApiErrorKind::BlockedTarget, "invalid URL"))?;
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(20))
        .connect_timeout(Duration::from_secs(8))
        .build()
        .map_err(|e| ApiError::new(ApiErrorKind::Transport, e.to_string()))?;
    for _ in 0..=MAX_REDIRECTS {
        validate_fetch_url(&current, policy).await?;
        let resp = client.get(current.clone())
            .header("User-Agent", concat!("papr/", env!("CARGO_PKG_VERSION")))
            .header("Accept", "text/html,application/xhtml+xml;q=0.8,*/*;q=0.1")
            .send().await.map_err(classify_transport)?;
        let status = resp.status();
        if status.is_redirection() {
            let loc = resp.headers().get("location").and_then(|v| v.to_str().ok())
                .ok_or_else(|| ApiError::new(ApiErrorKind::Protocol, "redirect without location"))?;
            current = current.join(loc).map_err(|_| ApiError::new(ApiErrorKind::BlockedTarget, "invalid redirect URL"))?;
            continue;
        }
        if !status.is_success() {
            return Err(classify_status(status, "temporary page fetch failed", None));
        }
        let ct = resp.headers().get("content-type").and_then(|v| v.to_str().ok()).map(str::to_string);
        let mut bytes = Vec::new();
        let mut resp = resp;
        while let Some(chunk) = resp.chunk().await.map_err(classify_transport)? {
            if bytes.len() + chunk.len() > MAX_BYTES {
                return Err(ApiError::new(ApiErrorKind::TooLarge, "page exceeds temporary extraction size limit"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let html = crate::ingestion::fetch::decode_html(&bytes, ct.as_deref());
        return Ok((html, current.to_string()));
    }
    Err(ApiError::new(ApiErrorKind::BlockedTarget, "too many redirects"))
}

/// Pure session result for a temporary full-text extract. Never persisted.
pub fn extract_temporary(html: &str, final_url: &str) -> AppResult<String> {
    let cleaned = crate::extraction::extract_article(html, final_url)?;
    Ok(sanitize::sanitize(&cleaned, Some(final_url)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_base_url_preserves_subpath_and_trims_slashes() {
        assert_eq!(normalize_base_url("https://reader.example.org/miniflux///").unwrap(), "https://reader.example.org/miniflux");
        assert_eq!(api_url("https://reader.example.org/miniflux", "/v1/entries"), "https://reader.example.org/miniflux/v1/entries");
        assert_eq!(api_url("https://reader.example.org", "v1/me"), "https://reader.example.org/v1/me");
    }

    #[test]
    fn normalize_base_url_rejects_credentials_query_fragment_and_bad_schemes() {
        for bad in ["https://u:p@example.org", "https://example.org/?x=1", "https://example.org/#f", "ftp://example.org", "not a url"] {
            assert!(normalize_base_url(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn version_gate_and_capabilities() {
        assert_eq!(parse_version("2.3.6"), Some((2, 3, 6)));
        assert_eq!(parse_version("v2.3.2-rc1"), Some((2, 3, 2)));
        assert_eq!(parse_version("nonsense"), None);
        let c = accounts::evaluate_capabilities(&VersionDto { version: "2.3.6".into(), commit: None });
        assert!(c.supported && c.ids_endpoint && c.absolute_starred && c.fetch_content && !c.advisory_only);
        let old = accounts::evaluate_capabilities(&VersionDto { version: "2.3.1".into(), commit: None });
        assert!(!old.supported);
        let mid = accounts::evaluate_capabilities(&VersionDto { version: "2.3.4".into(), commit: None });
        assert!(mid.supported && mid.advisory_only);
        let future = accounts::evaluate_capabilities(&VersionDto { version: "3.0.0".into(), commit: None });
        assert!(future.supported);
    }

    #[test]
    fn entry_filters_use_explicit_visible_scope_and_key_bounds() {
        let f = EntryFilters { read: None, starred: Some(true), after_entry_id: Some(10), before_entry_id: Some(50), direction_asc: true, limit: 25, ..Default::default() };
        let q = f.query(false);
        let statuses: Vec<_> = q.iter().filter(|(k, _)| k == "status").map(|(_, v)| v.as_str()).collect();
        assert_eq!(statuses, vec!["read", "unread"]);
        assert!(q.contains(&("order".into(), "id".into())));
        assert!(q.contains(&("starred".into(), "true".into())));
        assert!(q.contains(&("after_entry_id".into(), "10".into())));
        assert!(q.contains(&("before_entry_id".into(), "50".into())));
        assert!(!q.iter().any(|(k, _)| k == "globally_visible"));
        let idq = f.query(true);
        assert!(!idq.iter().any(|(k, _)| k == "order"));
        // Legacy /entries/ids accepts only one status parameter; explicit
        // only_status must not duplicate status=read&status=unread.
        let legacy = EntryFilters { only_status: Some("unread".into()), offset: Some(10000), limit: 10000, ..Default::default() };
        let lq = legacy.query(true);
        let ls: Vec<_> = lq.iter().filter(|(k, _)| k == "status").map(|(_, v)| v.as_str()).collect();
        assert_eq!(ls, vec!["unread"]);
        assert!(lq.contains(&("offset".into(), "10000".into())));
    }

    #[test]
    fn redaction_removes_token_shaped_fields() {
        let s = redact_secrets("error X-Auth-Token: secret123 token=abc and more\ncontrol");
        assert!(!s.contains("secret123"));
        assert!(!s.contains("abc"));
        assert!(!s.contains('\n'));
    }

    #[test]
    fn temporary_fetch_blocks_loopback_private_and_mapped_ip_targets() {
        for ip in ["127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1", "0.0.0.0", "::1", "fe80::1", "fd00::1", "::ffff:127.0.0.1"] {
            assert!(is_disallowed_ip(ip.parse().unwrap()), "{ip} must be blocked");
        }
        for ip in ["93.184.216.34", "1.1.1.1", "2606:2800:220:1:248:1893:25c8:1946"] {
            assert!(!is_disallowed_ip(ip.parse().unwrap()), "{ip} should be allowed");
        }
        let policy = TempFetchPolicy::default();
        assert!(!host_allowed("127.0.0.1", &policy));
        assert!(host_allowed("127.0.0.1", &TempFetchPolicy { allowed_private_hosts: vec!["127.0.0.1".into()] }));
    }

    #[tokio::test]
    async fn temporary_fetch_refuses_private_target_without_network() {
        let e = fetch_page_for_temp_extraction("http://127.0.0.1:1/secret", &TempFetchPolicy::default()).await.unwrap_err();
        assert_eq!(e.kind, ApiErrorKind::BlockedTarget);
        let e = fetch_page_for_temp_extraction("http://169.254.169.254/latest/meta-data", &TempFetchPolicy::default()).await.unwrap_err();
        assert_eq!(e.kind, ApiErrorKind::BlockedTarget);
    }

    #[tokio::test]
    async fn api_client_does_not_follow_redirects_with_token() {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_auth = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen_clone = seen_auth.clone();
        tokio::spawn(async move {
            for _ in 0..1 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 2048];
                let n = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                if req.contains("X-Auth-Token") || req.to_ascii_lowercase().contains("x-auth-token") { seen_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst); }
                let body = "redirecting";
                let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, format!("HTTP/1.1 302 Found\r\nLocation: http://example.invalid/steal\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let http = build_api_http_client(5, "none");
        let api = RestApi::new(http, &format!("http://{addr}"), "super-secret-token".into());
        let err = api.me().await.unwrap_err();
        assert_eq!(err.kind, ApiErrorKind::BlockedTarget);
        assert_eq!(seen_auth.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
