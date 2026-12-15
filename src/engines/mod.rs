pub mod altenar;
pub mod betonline;
pub mod betopenly;
pub mod betr_au;
pub mod bovada;
pub mod fanduel;
pub mod fliff;
pub mod kalshi;
pub mod kambi;
pub mod matchbook;
pub mod novig;
pub mod openbet_cms;
pub mod openbet_gateway;
pub mod polymarket;
pub mod prizepicks;
pub mod prophetx;
pub mod smarkets;
pub mod underdog;

use std::time::Duration;

use reqwest::Client;
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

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
