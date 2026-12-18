//! Dedicated Per-Book Rust Scraper Module: LowVig (`lowvig.rs`).
//!
//! Certified `GREEN_2LEG_ARB` sharp offshore book (`OC-W7-1`); direct public HTTP/2 JSON POST
//! (`api-offering.lowvig.ag`, `gsetting: lvnasite`) with native USD limits!

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::betonline::parse_game_offering;
use crate::engines::{note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::CanonicalOffer;

const LOWVIG_BY_LEAGUE_URL: &str = "https://api-offering.lowvig.ag/api/offering/Sports/offering-by-league";

const LOWVIG_LEAGUES: &[(&str, &str, &str, &str)] = &[
    ("football", "nfl", "football", "NFL"),
    ("football", "ncaa", "football", "CFB"),
    ("basketball", "nba", "basketball", "NBA"),
    ("basketball", "ncaa", "basketball", "NCAAB"),
    ("hockey", "nhl", "hockey", "NHL"),
    ("baseball", "mlb", "baseball", "MLB"),
];

pub async fn scrape_lowvig(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String, String, String)> = LOWVIG_LEAGUES
        .iter()
        .map(|(a, b, c, d)| ((*a).to_string(), (*b).to_string(), (*c).to_string(), (*d).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(api_sp, api_lg, canon_sp, canon_lg)| {
            let client = client.clone();
            async move {
                let body = serde_json::json!({
                    "Sport": api_sp,
                    "League": api_lg,
                    "ScheduleText": serde_json::Value::Null,
                    "filterTime": 0
                });
                let resp = client
                    .post(LOWVIG_BY_LEAGUE_URL)
                    .header("Accept", "application/json")
                    .header("Content-Type", "application/json")
                    .header("gsetting", "lvnasite")
                    .header("Origin", "https://www.lowvig.ag")
                    .header("Referer", "https://www.lowvig.ag/")
                    .header("utc-offset", "0")
                    .json(&body)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(
                        format!("HTTP {}", resp.status()).into(),
                    );
                }
                let bs = resp.bytes().await?;
                let len = bs.len();
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = val
                    .get("GameOffering")
                    .map(|go| parse_game_offering("lowvig", go, &canon_sp, Some(&canon_lg), observed_ms))
                    .unwrap_or_default();
                Ok((canon_sp, offs, len))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut active_sports: HashSet<String> = HashSet::new();

    for r in results {
        match r {
            Ok((sp, offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}", o.market_id_raw, o.selection_id_raw), o);
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("lowvig", &*e);
            }
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "lowvig".to_string(),
            engine: "lowvig".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: 100.0,
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_lowvig_game_offering_parser_clean_ids() {
        let sample = json!({
            "League": "NFL",
            "GamesDescription": [{
                "Game": {
                    "GameId": 551234,
                    "AwayTeam": "San Francisco 49ers",
                    "HomeTeam": "Los Angeles Chargers",
                    "WagerCutOff": "2026-12-18T01:15:00Z",
                    "Limit": { "MoneyLine": 5000.0, "Spread": 10000.0, "Total": 5000.0 },
                    "AwayLine": {
                        "MoneyLine": { "Line": -590.0 },
                        "SpreadLine": { "Point": -10.5, "Line": -108.0 },
                        "TotalLine": { "Point": 50.5, "Line": -110.0 }
                    },
                    "HomeLine": {
                        "MoneyLine": { "Line": 440.0 },
                        "SpreadLine": { "Point": 10.5, "Line": -112.0 },
                        "TotalLine": { "Point": 50.5, "Line": -110.0 }
                    }
                }
            }]
        });
        let offs = parse_game_offering("lowvig", &sample, "football", Some("NFL"), 1797500000000);
        assert_eq!(offs.len(), 6);
        assert!(offs.iter().all(|o| o.book == "lowvig" && !o.market_id_raw.contains(':') && !o.selection_id_raw.contains(':')));
    }
}
