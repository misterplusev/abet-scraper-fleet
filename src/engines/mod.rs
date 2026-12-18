pub mod altenar;
pub mod betconstruct;
pub mod betmgm;
pub mod betonline;
pub mod betopenly;
pub mod betr_au;
pub mod betway;
pub mod bookmaker;
pub mod bovada;
pub mod draftkings;
pub mod espnbet;
pub mod fanduel;
pub mod fliff;
pub mod gemini;
pub mod hardrock;
pub mod kalshi;
pub mod kambi;
pub mod kambi_gate;
pub mod lowvig;
pub mod manifold;
pub mod matchbook;
pub mod novig;
pub mod openbet_cms;
pub mod openbet_gateway;
pub mod polymarket;
pub mod predictit;
pub mod prizepicks;
pub mod prophetx;
pub mod smarkets;
pub mod theoddsapi_shared;
pub mod underdog;

use std::time::Duration;

use reqwest::Client;
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

/// Explicit separation between verified upstream native selection IDs and documented local composite keys
/// (`CODEX-28` `ENGINES.md` audit requirement across all 18 Rust scraper engines).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SelectionIdentityMode {
    /// Reads an unambiguous upstream selection/runner/token identifier (strictly rejecting JSON null/non-IDs).
    VerifiedNativeUpstream,
    /// Upstream public feed omits per-outcome selection IDs; key is deterministically composed locally.
    DocumentedLocalComposite,
    /// Isolated DFS pick'em venue (never admitted to 2-way sportsbook `/ingest`).
    DfsIsolatedNative,
}

pub const ENGINE_SELECTION_IDENTITY_REGISTRY: &[(&str, SelectionIdentityMode)] = &[
    ("altenar", SelectionIdentityMode::VerifiedNativeUpstream),
    ("betconstruct", SelectionIdentityMode::VerifiedNativeUpstream),
    ("betmgm", SelectionIdentityMode::DocumentedLocalComposite),
    ("betonline", SelectionIdentityMode::DocumentedLocalComposite),
    ("betopenly", SelectionIdentityMode::VerifiedNativeUpstream),
    ("betr_au", SelectionIdentityMode::DocumentedLocalComposite),
    ("betway", SelectionIdentityMode::VerifiedNativeUpstream),
    ("bookmaker", SelectionIdentityMode::DocumentedLocalComposite),
    ("bovada", SelectionIdentityMode::VerifiedNativeUpstream),
    ("draftkings", SelectionIdentityMode::VerifiedNativeUpstream),
    ("espnbet", SelectionIdentityMode::DocumentedLocalComposite),
    ("fanduel", SelectionIdentityMode::VerifiedNativeUpstream),
    ("fliff", SelectionIdentityMode::DocumentedLocalComposite),
    ("gemini", SelectionIdentityMode::VerifiedNativeUpstream),
    ("hardrock", SelectionIdentityMode::DocumentedLocalComposite),
    ("kalshi", SelectionIdentityMode::DocumentedLocalComposite),
    ("kambi", SelectionIdentityMode::VerifiedNativeUpstream),
    ("lowvig", SelectionIdentityMode::DocumentedLocalComposite),
    ("manifold", SelectionIdentityMode::DocumentedLocalComposite),
    ("matchbook", SelectionIdentityMode::VerifiedNativeUpstream),
    ("novig", SelectionIdentityMode::VerifiedNativeUpstream),
    ("openbet_cms", SelectionIdentityMode::VerifiedNativeUpstream),
    ("openbet_gateway", SelectionIdentityMode::VerifiedNativeUpstream),
    ("polymarket", SelectionIdentityMode::VerifiedNativeUpstream),
    ("predictit", SelectionIdentityMode::VerifiedNativeUpstream),
    ("prizepicks", SelectionIdentityMode::DfsIsolatedNative),
    ("prophetx", SelectionIdentityMode::VerifiedNativeUpstream),
    ("smarkets", SelectionIdentityMode::VerifiedNativeUpstream),
    ("underdog", SelectionIdentityMode::DfsIsolatedNative),
];

#[allow(dead_code)]
pub fn engine_selection_identity_mode(engine: &str) -> Option<SelectionIdentityMode> {
    ENGINE_SELECTION_IDENTITY_REGISTRY
        .iter()
        .find(|(name, _)| *name == engine)
        .map(|(_, mode)| *mode)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_book_that_returns_nothing_is_asked_less_and_less_often() {
        let s: Vec<u64> = [1, 2, 3, 6, 7, 50].iter().map(|n| empty_backoff(*n).as_secs()).collect();
        assert_eq!(s, vec![5, 10, 20, 160, 300, 300]);
    }

    #[test]
    fn test_engine_selection_identity_registry_covers_all_29_engines() {
        assert_eq!(ENGINE_SELECTION_IDENTITY_REGISTRY.len(), 29);
        assert_eq!(
            engine_selection_identity_mode("draftkings"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("betmgm"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("hardrock"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("espnbet"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("lowvig"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("betway"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("bookmaker"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("betconstruct"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("gemini"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("manifold"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("predictit"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("polymarket"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("fanduel"),
            Some(SelectionIdentityMode::VerifiedNativeUpstream)
        );
        assert_eq!(
            engine_selection_identity_mode("kalshi"),
            Some(SelectionIdentityMode::DocumentedLocalComposite)
        );
        assert_eq!(
            engine_selection_identity_mode("underdog"),
            Some(SelectionIdentityMode::DfsIsolatedNative)
        );
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BookTelemetry {
    pub book: String,
    pub engine: String,
    pub cycle_ms: f64,
    pub tier0_ms: f64,
    pub http_requests: usize,
    pub raw_kb: f64,
    pub sports_active: usize,
    pub leagues_count: usize,
    pub upstream_total_events: Option<usize>,
    pub captured_events: usize,
    pub completeness_pct: f64,
    pub total_offers: usize,
    pub prop_offers: usize,
    pub discrete_equiv_offers: usize,
    pub offers_with_limit_usd: usize,
    pub market_families_count: usize,
    pub errors_count: usize,
    pub masked_geo_blocked: bool,
}

#[derive(Debug, Clone)]
pub struct BookCycleResult {
    pub telemetry: BookTelemetry,
    pub offers: Vec<CanonicalOffer>,
}

static LAST_ERRORS: std::sync::Mutex<std::collections::BTreeMap<String, (i64, String)>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Remembers why a book last failed; shown as `last_error` on `/health`. Never pass a URL (they carry keys).
pub fn note_error(book: &str, msg: &str) {
    let mut g = LAST_ERRORS.lock().unwrap_or_else(|e| e.into_inner());
    let short: String = msg.chars().take(160).collect();
    g.insert(book.to_string(), (chrono::Utc::now().timestamp_millis(), short));
}

pub fn last_errors() -> std::collections::BTreeMap<String, (i64, String)> {
    LAST_ERRORS.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// `note_error` for a failed fetch: the HTTP status or the root cause, never the URL.
pub fn note_fetch_error(book: &str, e: &(dyn std::error::Error + Send + Sync + 'static)) {
    let msg = match e.downcast_ref::<reqwest::Error>() {
        Some(r) => match r.status() {
            Some(s) => format!("HTTP {}", s.as_u16()),
            None => {
                let mut msg = String::from("request failed");
                let mut src = std::error::Error::source(r);
                while let Some(inner) = src {
                    msg = inner.to_string();
                    src = inner.source();
                }
                if r.is_timeout() { format!("timeout ({msg})") } else { msg }
            }
        },
        None => e.to_string(),
    };
    note_error(book, &msg);
}

/// Pause before asking again after `streak` cycles in a row without a single offer: 5 s doubling to 5 min.
pub fn empty_backoff(streak: u32) -> Duration {
    Duration::from_secs((5u64 << streak.saturating_sub(1).min(6)).min(300))
}

/// Transport error text without the URL, down to its root cause ("connection reset", "GOAWAY", ...).
pub fn short_reqwest_err(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut msg = e.to_string();
    let mut src = std::error::Error::source(&e);
    while let Some(inner) = src {
        msg = inner.to_string();
        src = inner.source();
    }
    if e.is_timeout() {
        msg = format!("timeout ({msg})");
    }
    msg
}

pub fn build_http2_client() -> Client {
    Client::builder()
        .user_agent("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_keepalive(Duration::from_secs(30))
        .connect_timeout(Duration::from_secs(6))
        .timeout(Duration::from_secs(12))
        .gzip(true)
        .brotli(true)
        .build()
        .expect("failed to build reqwest HTTP/2 client")
}
