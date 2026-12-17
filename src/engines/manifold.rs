//! Exchange Engine (Pure Rust Async HTTP/2): Manifold Markets (`manifold_v0_rest`).
//!
//! Verified in OC-W12-4:
//!   `GET https://api.manifold.markets/v0/markets?limit=100`
//!   Only `outcomeType == "BINARY"` markets carry a numeric `probability` in `0..1`;
//!   non-binary markets are skipped cleanly without fabricating probabilities.

use std::collections::HashSet;
use std::time::Instant;

use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, json_id_str, norm_sport, norm_text, CanonicalOffer,
};

const MANIFOLD_URL: &str = "https://api.manifold.markets/v0/markets?limit=100";

pub fn parse_manifold_markets(val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    let mut offers = Vec::new();

    for m in arr {
        if m.get("isResolved").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
        }
        let otype = m.get("outcomeType").and_then(|v| v.as_str()).unwrap_or("");
        if otype != "BINARY" {
            continue;
        }
        let id = json_id_str(m.get("id"));
        if id.is_empty() {
            continue;
        }
        let Some(p_yes) = m.get("probability").and_then(|v| v.as_f64()) else {
            continue;
        };
        if !p_yes.is_finite() || p_yes <= 0.005 || p_yes >= 0.995 {
            continue;
        }
        let question = m.get("question").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if question.is_empty() {
            continue;
        }
        let league_raw = m
            .get("sportsLeague")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("PREDICTION");
        let sp = norm_sport(league_raw);
        let league = league_raw.to_uppercase();
        let start_iso = m
            .get("sportsStartTimestamp")
            .or_else(|| m.get("closeTime"))
            .and_then(|v| v.as_i64())
            .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
            .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_default();
        let liq = m
            .get("totalLiquidity")
            .and_then(|v| v.as_f64())
            .filter(|x| x.is_finite() && *x > 0.0)
            .map(|x| (x * 100.0).round() / 100.0);

        let ev_key = canonical_event_key(&sp, &id, "", &start_iso);
        let subj = norm_text(&question);

        for (side_label, suffix, p) in [("Yes", "yes", p_yes), ("No", "no", 1.0 - p_yes)] {
            if p <= 0.005 || p >= 0.995 {
                continue;
            }
            let dec = 1.0 / p;
            if !dec.is_finite() || dec <= 1.0001 {
                continue;
            }
            offers.push(CanonicalOffer {
                book: "manifold".to_string(),
                sport: sp.clone(),
                league: league.clone(),
                event_id_raw: id.clone(),
                event_name: question.clone(),
                away_team: String::new(),
                home_team: String::new(),
                start_time_utc: start_iso.clone(),
                is_live: false,
                market_id_raw: id.clone(),
                raw_market_type: "manifold_v0_rest".to_string(),
                raw_market_name: format!("{question} (raw_p={p:.4})"),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: "exchange_binary".to_string(),
                period: "full_game".to_string(),
                subject: subj.clone(),
                canonical_predicate: format!("BINARY:{}:{}", suffix.to_ascii_uppercase(), subj),
                equiv_mode: "exact".to_string(),
                settlement_rule: "exchange_binary".to_string(),
                selection_raw: side_label.to_string(),
                selection_id_raw: format!("{id}:{suffix}"),
                handicap: None,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: decimal_to_american(dec),
                limit_usd: liq,
                observed_at_ms: observed_ms,
            });
        }
    }
    offers
}

pub async fn scrape_manifold(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;

    let offers = match client
        .get(MANIFOLD_URL)
        .header("Accept", "application/json")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(b) => {
                raw_bytes = b.len();
                match serde_json::from_slice::<Value>(&b) {
                    Ok(v) => parse_manifold_markets(&v, observed_ms),
                    Err(_) => {
                        errors += 1;
                        Vec::new()
                    }
                }
            }
            Err(_) => {
                errors += 1;
                Vec::new()
            }
        },
        _ => {
            errors += 1;
            Vec::new()
        }
    };

    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
    let events_set: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let sports_set: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues_set: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let families_set: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "manifold".to_string(),
            engine: "manifold".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: 1,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports_set.len(),
            leagues_count: leagues_set.len(),
            upstream_total_events: Some(events_set.len()),
            captured_events: events_set.len(),
            completeness_pct: if events_set.is_empty() { 0.0 } else { 100.0 },
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: offers.iter().filter(|o| o.limit_usd.is_some()).count(),
            market_families_count: families_set.len(),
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
    fn test_manifold_binary_only_parser() {
        let sample = json!([
            {
                "id": "m1",
                "question": "Will Boston win Game 1?",
                "outcomeType": "BINARY",
                "probability": 0.625,
                "totalLiquidity": 500.0,
                "closeTime": 1797552000000i64,
                "sportsLeague": "NBA",
                "isResolved": false
            },
            {
                "id": "m2",
                "question": "Multiple choice market",
                "outcomeType": "MULTIPLE_CHOICE",
                "isResolved": false
            }
        ]);
        let offs = parse_manifold_markets(&sample, 1797500000000);
        assert_eq!(offs.len(), 2);
        assert_eq!(offs[0].book, "manifold");
        assert_eq!(offs[0].selection_id_raw, "m1:yes");
        assert!((offs[0].price_decimal - 1.6).abs() < 0.001);
        assert_eq!(offs[1].selection_id_raw, "m1:no");
    }
}
