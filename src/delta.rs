//! Compact In-Memory Delta-Only Emitter + Cloud Hub `/ingest` Pusher (Rust).
//!
//! Noise-Filtered Storage Law:
//!   - Always emits real price changes (|Δdecimal| > 0.0001).
//!   - Emits limit changes ONLY on meaningful jumps (|Δlimit| >= $250 AND ratio >= 1.5x or <= 0.67x),
//!     filtering out $1 retail orderbook flickers so 50 zero-sleep books fit in ~15-30 GB/month!
//!   - Emits `limit_raised_odds_shortened = true` sharp steam signals when a book raises limits
//!     (>= $500 and >= 1.5x) while shortening decimal odds.
//!   - When `HUB_PUSH_URL` is configured in cloud daemon mode, compresses changed deltas with gzip
//!     and POSTs non-blocking to our 16 GB HF Rust Hub `/ingest`.

use std::collections::{HashMap, VecDeque};
use std::io::Write;

use flate2::{write::GzEncoder, Compression};
use reqwest::Client;
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

#[derive(Debug, Clone, Serialize)]
pub struct PriceDelta {
    pub book: String,
    pub sport: String,
    pub event_name: String,
    pub market_family: String,
    pub subject: String,
    pub predicate: String,
    pub canonical_offer_key: String,
    pub prev_decimal: Option<f64>,
    pub new_decimal: f64,
    pub prev_limit_usd: Option<f64>,
    pub new_limit_usd: Option<f64>,
    pub limit_raised_odds_shortened: bool,
    pub observed_at_ms: i64,
}

#[derive(Debug, Default)]
pub struct DeltaTracker {
    state: HashMap<String, (f64, Option<f64>)>,
    pub total_deltas_emitted: usize,
    pub total_price_deltas: usize,
    pub total_major_limit_deltas: usize,
    pub total_limit_raise_steam_signals: usize,
    pub total_compressed_delta_bytes: usize,
    pub recent_deltas: VecDeque<PriceDelta>,
    pub recent_steam: VecDeque<PriceDelta>,
}

impl DeltaTracker {
    pub fn ingest(&mut self, offers: &[CanonicalOffer]) -> Vec<PriceDelta> {
        let mut changed: Vec<PriceDelta> = Vec::new();
        for o in offers {
            // Key by (book, raw market_id, raw selection, handicap) so distinct alt-markets never collide
            let key = format!("{}|{}|{}|{:?}", o.book, o.market_id_raw, o.selection_raw, o.handicap);
            match self.state.get(&key).copied() {
                None => {
                    self.state.insert(key, (o.price_decimal, o.limit_usd));
                }
                Some((prev_dec, prev_lim)) => {
                    let price_changed = (o.price_decimal - prev_dec).abs() > 1e-4;
                    let major_limit_changed = match (prev_lim, o.limit_usd) {
                        (Some(a), Some(b)) => {
                            let diff = (b - a).abs();
                            let ratio = if a > 1.0 { b / a } else { 2.0 };
                            diff >= 250.0 && (ratio >= 1.5 || ratio <= 0.67)
                        }
                        _ => false,
                    };

                    if price_changed || major_limit_changed {
                        let limit_steam = match (prev_lim, o.limit_usd) {
                            (Some(a), Some(b)) => b >= 500.0 && b >= a * 1.5 && o.price_decimal < prev_dec,
                            _ => false,
                        };
                        if price_changed {
                            self.total_price_deltas += 1;
                        }
                        if major_limit_changed {
                            self.total_major_limit_deltas += 1;
                        }
                        if limit_steam {
                            self.total_limit_raise_steam_signals += 1;
                        }
                        self.state.insert(key, (o.price_decimal, o.limit_usd));
                        let delta = PriceDelta {
                            book: o.book.clone(),
                            sport: o.sport.clone(),
                            event_name: o.event_name.clone(),
                            market_family: o.canonical_market_family.clone(),
                            subject: o.subject.clone(),
                            predicate: o.canonical_predicate.clone(),
                            canonical_offer_key: o.canonical_offer_key(),
                            prev_decimal: Some(prev_dec),
                            new_decimal: o.price_decimal,
                            prev_limit_usd: prev_lim,
                            new_limit_usd: o.limit_usd,
                            limit_raised_odds_shortened: limit_steam,
                            observed_at_ms: o.observed_at_ms,
                        };
                        self.recent_deltas.push_front(delta.clone());
                        if self.recent_deltas.len() > 200 {
                            self.recent_deltas.pop_back();
                        }
                        if limit_steam {
                            self.recent_steam.push_front(delta.clone());
                            if self.recent_steam.len() > 100 {
                                self.recent_steam.pop_back();
                            }
                        }
                        changed.push(delta);
                    }
                }
            }
        }
        if !changed.is_empty() {
            self.total_deltas_emitted += changed.len();
            if let Ok(gz) = compress_deltas_gzip(&changed) {
                self.total_compressed_delta_bytes += gz.len();
            }
        }
        changed
    }
}

pub fn compress_deltas_gzip(deltas: &[PriceDelta]) -> Result<Vec<u8>, std::io::Error> {
    let json_bytes = serde_json::to_vec(deltas).unwrap_or_default();
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&json_bytes)?;
    enc.finish()
}

/// Optional cloud Hub `/ingest` delta pusher — ONLY fires when HUB_PUSH_URL env var is set.
pub async fn push_deltas_to_hub(client: &Client, hub_url: &str, token: Option<&str>, deltas: &[PriceDelta]) -> Result<u16, String> {
    if deltas.is_empty() {
        return Ok(204);
    }
    let gz = compress_deltas_gzip(deltas).map_err(|e| e.to_string())?;
    let mut req = client
        .post(hub_url)
        .header("Content-Type", "application/json")
        .header("Content-Encoding", "gzip")
        .body(gz);
    if let Some(tok) = token {
        if !tok.is_empty() {
            req = req.header("Authorization", format!("Bearer {tok}"));
        }
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    Ok(resp.status().as_u16())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rosetta::CanonicalOffer;

    fn sample_offer(dec: f64, lim: Option<f64>) -> CanonicalOffer {
        CanonicalOffer {
            book: "matchbook".to_string(),
            sport: "football".to_string(),
            league: "NFL".to_string(),
            event_id_raw: "1".to_string(),
            event_name: "A @ B".to_string(),
            away_team: "A".to_string(),
            home_team: "B".to_string(),
            start_time_utc: "2026-12-15T00:00:00Z".to_string(),
            is_live: false,
            market_id_raw: "m1".to_string(),
            raw_market_type: "ML".to_string(),
            raw_market_name: "Moneyline".to_string(),
            canonical_event_key: "football:2026-12-15:a|b".to_string(),
            canonical_market_family: "moneyline".to_string(),
            period: "full_game".to_string(),
            subject: "a".to_string(),
            canonical_predicate: "SEL:a".to_string(),
            equiv_mode: "exact".to_string(),
            settlement_rule: "incl_ot".to_string(),
            selection_raw: "A".to_string(),
            handicap: None,
            price_decimal: dec,
            price_american: Some(-110),
            limit_usd: lim,
            observed_at_ms: 1000,
        }
    }

    #[test]
    fn filters_small_1_dollar_depth_flicker_but_catches_limit_raise_steam() {
        let mut tr = DeltaTracker::default();
        assert!(tr.ingest(&[sample_offer(1.95, Some(200.0))]).is_empty());
        // $1 depth flicker with unchanged price -> filtered out!
        assert!(tr.ingest(&[sample_offer(1.95, Some(201.0))]).is_empty());
        // Limit jumps $200 -> $1,000 AND odds shorten 1.95 -> 1.85 -> emits sharp limit steam!
        let d = tr.ingest(&[sample_offer(1.85, Some(1000.0))]);
        assert_eq!(d.len(), 1);
        assert!(d[0].limit_raised_odds_shortened);
        assert_eq!(tr.total_limit_raise_steam_signals, 1);
    }
}
