//! Session-only temporary full-text extraction for REST-managed articles.
//! The result never touches SQLite, FTS, persistent AI/translation caches,
//! or Miniflux. It is only a display enhancement with a bounded in-memory LRU.

use super::{extract_temporary, fetch_page_for_temp_extraction, ApiError, TempFetchPolicy};
use crate::error::{AppError, AppResult};
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub const MAX_ENTRIES: usize = 30;
pub const MAX_BYTES: usize = 20 * 1024 * 1024;
pub const TTL_SECS: u64 = 30 * 60;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TempExtraction {
    pub source: String,
    pub html: String,
    pub url: String,
    pub extraction_method: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TempCacheKey {
    pub account_id: String,
    pub local_article_id: i64,
    pub binding_revision: i64,
    pub content_revision: i64,
    pub url: String,
    pub method: String,
}

struct CacheEntry {
    value: TempExtraction,
    bytes: usize,
    inserted: Instant,
    last_used: u64,
}

/// Bounded LRU with TTL. Holds only sanitized HTML and metadata in process
/// memory; dropped on process exit. No disk, DB, localStorage, or IndexedDB.
pub struct TempExtractionCache {
    entries: HashMap<TempCacheKey, CacheEntry>,
    /// Session-only derived results (summary/translation) keyed independently
    /// from extraction and never persisted. Bounded by the same byte budget.
    derived: HashMap<(TempCacheKey, String), CacheEntry>,
    total_bytes: usize,
    seq: u64,
    ttl: Duration,
}

impl Default for TempExtractionCache {
    fn default() -> Self { Self::new() }
}

impl TempExtractionCache {
    pub fn new() -> Self {
        Self { entries: HashMap::new(), derived: HashMap::new(), total_bytes: 0, seq: 0, ttl: Duration::from_secs(TTL_SECS) }
    }

    pub fn get(&mut self, key: &TempCacheKey) -> Option<&TempExtraction> {
        let fresh = self.entries.get(key).is_some_and(|e| e.inserted.elapsed() <= self.ttl);
        if !fresh { self.remove(key); return None; }
        self.seq += 1;
        let s = self.seq;
        let e = self.entries.get_mut(key)?;
        e.last_used = s;
        Some(&e.value)
    }

    fn remove(&mut self, key: &TempCacheKey) {
        if let Some(old) = self.entries.remove(key) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); }
    }

    pub fn clear(&mut self) { self.entries.clear(); self.derived.clear(); self.total_bytes = 0; }

    /// Store a session-only derived output for a temporary extraction key
    /// (e.g. "summary" or "translation:<lang>:<engine>"). Never persisted.
    /// Evicts expired entries and least-recently-used derived results to stay
    /// within the shared byte budget; it never evicts a cached extraction just
    /// to make room for a derived fragment.
    pub fn insert_derived(&mut self, key: TempCacheKey, kind: &str, html: String) {
        let bytes = html.len().saturating_mul(2);
        if bytes > MAX_BYTES { return; }
        let lookup = (key, kind.to_string());
        if let Some(old) = self.derived.remove(&lookup) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); }
        let expired: Vec<(TempCacheKey, String)> = self.derived.iter().filter(|(_, e)| e.inserted.elapsed() > self.ttl).map(|(k, _)| k.clone()).collect();
        for k in expired { if let Some(old) = self.derived.remove(&k) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); } }
        while self.total_bytes + bytes > MAX_BYTES {
            let oldest = self.derived.iter().min_by_key(|(_, e)| e.last_used).map(|(k, _)| k.clone());
            match oldest { Some(k) => { if let Some(old) = self.derived.remove(&k) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); } } None => break }
        }
        if self.total_bytes + bytes > MAX_BYTES { return; }
        self.seq += 1;
        self.total_bytes += bytes;
        self.derived.insert(lookup, CacheEntry { value: TempExtraction { source: "temporary".into(), html, url: String::new(), extraction_method: kind.to_string(), bytes }, bytes, inserted: Instant::now(), last_used: self.seq });
    }

    pub fn get_derived(&mut self, key: &TempCacheKey, kind: &str) -> Option<String> {
        let lookup = (key.clone(), kind.to_string());
        let fresh = self.derived.get(&lookup).is_some_and(|e| e.inserted.elapsed() <= self.ttl);
        if !fresh {
            if let Some(old) = self.derived.remove(&lookup) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); }
            return None;
        }
        self.seq += 1;
        let s = self.seq;
        let e = self.derived.get_mut(&lookup)?;
        e.last_used = s;
        Some(e.value.html.clone())
    }

    /// Drop every temporary extraction and derived result for one article
    /// (e.g. when an explicit retry/re-extract happens or content changes).
    pub fn invalidate_article(&mut self, article_id: i64) {
        let keys: Vec<TempCacheKey> = self.entries.keys().filter(|k| k.local_article_id == article_id).cloned().collect();
        for k in keys { self.remove(&k); }
        let dkeys: Vec<(TempCacheKey, String)> = self.derived.keys().filter(|(k, _)| k.local_article_id == article_id).cloned().collect();
        for k in dkeys { if let Some(old) = self.derived.remove(&k) { self.total_bytes = self.total_bytes.saturating_sub(old.bytes); } }
    }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
    pub fn len(&self) -> usize { self.entries.len() }

    /// Insert only if under both the entry-count and byte budgets; evict LRU
    /// entries and expired entries as needed. Oversized single results are not cached.
    pub fn insert(&mut self, key: TempCacheKey, value: TempExtraction) {
        let bytes = value.bytes;
        if bytes > MAX_BYTES { return; }
        self.remove(&key);
        while !self.entries.is_empty() && (self.entries.len() >= MAX_ENTRIES || self.total_bytes + bytes > MAX_BYTES) {
            let oldest = self.entries.iter().min_by_key(|(_, e)| (e.inserted.elapsed() > self.ttl, e.last_used)).map(|(k, _)| k.clone());
            match oldest { Some(k) => self.remove(&k), None => break }
        }
        self.seq += 1;
        self.total_bytes += bytes;
        self.entries.insert(key, CacheEntry { value, bytes, inserted: Instant::now(), last_used: self.seq });
    }
}

/// Validate that an article may receive temporary extraction under the REST
/// policy. A REST account only opts into automatic extraction explicitly;
/// explicit per-article user action is always allowed while reading.
pub fn rest_temp_url(url: Option<&str>) -> AppResult<String> {
    let raw = url.map(str::trim).filter(|u| !u.is_empty()).ok_or_else(|| AppError::code("restNoArticleUrl"))?;
    let parsed = url::Url::parse(raw).map_err(|_| AppError::code("restInvalidUrl"))?;
    if !matches!(parsed.scheme(), "http" | "https") { return Err(AppError::code("restInvalidUrl")); }
    Ok(parsed.to_string())
}

/// Fetch + extract a temporary full text. `html` is sanitized; nothing is
/// written to the database or any disk cache. Returns a structured result
/// suitable for the current Reader only, keyed by caller-controlled LRU.
pub async fn extract_rest_temporary(url: &str, policy: &TempFetchPolicy) -> AppResult<TempExtraction> {
    let (html, final_url) = fetch_page_for_temp_extraction(url, policy).await.map_err(page_err)?;
    // Readability is pure CPU work; run it off the async runtime.
    let cleaned = tokio::task::spawn_blocking(move || extract_temporary(&html, &final_url))
        .await
        .map_err(|e| AppError::other(format!("temporary extraction task: {e}")))??;
    if cleaned.trim().is_empty() { return Err(AppError::code("restTemporaryExtractionEmpty")); }
    Ok(TempExtraction { source: "temporary".into(), html: cleaned, url: String::new(), extraction_method: "readability".into(), bytes: 0 })
}

/// Whether automatic client-side extraction is permitted for a REST feed.
/// REST never inherits the global or per-feed local `open_mode` / auto-extract
/// preference. Only the account's own explicit opt-in enables auto extraction
/// when an article is opened. Manual per-article extraction remains a user act.
pub fn rest_auto_extract_allowed(auto_extract_enabled: bool, display_mode: &str, is_rest: bool) -> bool {
    if !is_rest { return true; }
    auto_extract_enabled && display_mode == "extracted"
}

fn page_err(e: ApiError) -> AppError {
    AppError::Other(format!("restTemporaryFetchFailed: {:?}", e.kind))
}

/// Pure key derivation for the session cache; excludes temporary results from
/// any authoritative cache/hash.
pub fn cache_key(account_id: &str, local_article_id: i64, binding_revision: i64, content_revision: i64, url: &str, method: &str) -> TempCacheKey {
    TempCacheKey {
        account_id: account_id.to_string(),
        local_article_id,
        binding_revision,
        content_revision,
        url: url.to_string(),
        method: method.to_string(),
    }
}

/// Mark extracted HTML bytes for the cache budget (the HTML is also held as a
/// String so the budget counts it twice conservatively). Never writes to disk.
pub fn finalize_for_cache(mut value: TempExtraction) -> TempExtraction {
    value.bytes = value.html.len().saturating_mul(2);
    value
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_results_are_session_scoped_and_invalidated() {
        let mut cache = TempExtractionCache::new();
        let key = cache_key("a", 1, 1, 2, "https://e/1", "readability");
        let base = TempExtraction { source: "temporary".into(), html: "<p>full text</p>".into(), url: "https://e/1".into(), extraction_method: "readability".into(), bytes: 0 };
        cache.insert(key.clone(), finalize_for_cache(base));
        assert!(cache.get_derived(&key, "summary").is_none());
        cache.insert_derived(key.clone(), "summary", "**TL;DR** summary".into());
        cache.insert_derived(key.clone(), "translation:zh:llm", "<p>译文</p>".into());
        assert_eq!(cache.get_derived(&key, "summary").as_deref(), Some("**TL;DR** summary"));
        assert_eq!(cache.get_derived(&key, "translation:zh:llm").as_deref(), Some("<p>译文</p>"));
        // Different content revision or derived kind never shares a cache entry.
        let other_rev = cache_key("a", 1, 1, 3, "https://e/1", "readability");
        assert!(cache.get_derived(&other_rev, "summary").is_none());
        assert!(cache.get_derived(&key, "translation:ja:llm").is_none());
        // Invalidating the article removes extraction and derived results.
        cache.invalidate_article(1);
        assert!(cache.is_empty());
        assert!(cache.get_derived(&key, "summary").is_none());
        // It never exposes a persistent struct path; all is process memory only.
        assert_eq!(cache.total_bytes, 0);
    }
}
