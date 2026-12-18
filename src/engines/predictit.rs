//! Exchange Engine (Pure Rust Async HTTP/2): PredictIt (`predictit_rest`).
//!
//! Verified in OC-W12-4:
//!   `GET https://www.predictit.org/api/marketdata/all/`
//!   Contracts carry `bestBuyYesCost` / `bestBuyNoCost` / `lastTradePrice` in decimal dollars `0..1`.

use std::collections::HashSet;
use std::time::Instant;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_error, note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, json_id_str, norm_text, CanonicalOffer,
};

const PREDICTIT_URL: &str = "https://www.predictit.org/api/marketdata/all/";

pub fn parse_predictit_all(val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(markets) = val.get("markets").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut offers = Vec::new();

    for m in markets {
        let m_status = m.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if !m_status.eq_ignore_ascii_case("Open") {
            continue;
        }
        let mid = json_id_str(m.get("id"));
        if mid.is_empty() {
            continue;
        }
        let mname = m
            .get("name")
            .or_else(|| m.get("shortName"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let ts_iso = m
            .get("timeStamp")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let ev_key = canonical_event_key("prediction", &mid, "", &ts_iso);

        let Some(contracts) = m.get("contracts").and_then(|v| v.as_array()) else {
            continue;
        };
        for c in contracts {
            let c_status = c.get("status").and_then(|v| v.as_str()).unwrap_or("");
            if !c_status.eq_ignore_ascii_case("Open") {
                continue;
            }
            let cid = json_id_str(c.get("id"));
            if cid.is_empty() {
                continue;
            }
            let cname = c
                .get("name")
                .or_else(|| c.get("shortName"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if cname.is_empty() {
                continue;
            }

            let p_yes = c
                .get("bestBuyYesCost")
                .and_then(|v| v.as_f64())
                .or_else(|| c.get("lastTradePrice").and_then(|v| v.as_f64()))
                .filter(|p| p.is_finite() && *p > 0.005 && *p < 0.995);

            if let Some(p) = p_yes {
                let dec = 1.0 / p;
                if dec.is_finite() && dec > 1.0001 {
                    let subj = norm_text(&cname);
                    offers.push(CanonicalOffer {
                        book: "predictit".to_string(),
                        sport: "prediction".to_string(),
                        league: "PREDICTIT".to_string(),
                        event_id_raw: mid.clone(),
                        event_name: if !mname.is_empty() { mname.clone() } else { mid.clone() },
                        away_team: String::new(),
                        home_team: String::new(),
                        start_time_utc: ts_iso.clone(),
                        is_live: false,
                        market_id_raw: mid.clone(),
                        raw_market_type: "predictit_rest".to_string(),
                        raw_market_name: format!("{mname} (raw_usd={p:.2})"),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "exchange_binary".to_string(),
                        period: "full_game".to_string(),
                        subject: subj.clone(),
                        canonical_predicate: format!("SEL:{subj}"),
                        equiv_mode: "exact".to_string(),
                        settlement_rule: "exchange_binary".to_string(),
                        selection_raw: cname,
                        selection_id_raw: cid,
                        handicap: None,
                        price_decimal: (dec * 10000.0).round() / 10000.0,
                        price_american: decimal_to_american(dec),
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }
        }
    }
    offers
}

pub async fn scrape_predictit(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;

    let offers = match client
        .get(PREDICTIT_URL)
        .header("Accept", "application/json")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(b) => {
                raw_bytes = b.len();
                match serde_json::from_slice::<Value>(&b) {
                    Ok(v) => parse_predictit_all(&v, observed_ms),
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
        Ok(resp) => {
            errors += 1;
            note_error("predictit", &format!("HTTP {}", resp.status().as_u16()));
            Vec::new()
        }
        Err(e) => {
            errors += 1;
            note_fetch_error("predictit", &e);
            Vec::new()
        }
    };

    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
    let events_set: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let families_set: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "predictit".to_string(),
            engine: "predictit".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: 1,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: if offers.is_empty() { 0 } else { 1 },
            leagues_count: if offers.is_empty() { 0 } else { 1 },
            upstream_total_events: Some(events_set.len()),
            captured_events: events_set.len(),
            completeness_pct: if events_set.is_empty() { 0.0 } else { 100.0 },
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: 0,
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
    fn test_predictit_contracts_parser() {
        let sample = json!({
            "markets": [{
                "id": 7456,
                "name": "Who will win?",
                "status": "Open",
                "timeStamp": "2026-12-17T08:00:00Z",
                "contracts": [
                    {"id": 1001, "name": "Candidate A", "status": "Open", "bestBuyYesCost": 0.50, "lastTradePrice": 0.49},
                    {"id": 1002, "name": "Closed B", "status": "Closed", "bestBuyYesCost": 0.25}
                ]
            }]
        });
        let offs = parse_predictit_all(&sample, 1797500000000);
        assert_eq!(offs.len(), 1);
        assert_eq!(offs[0].book, "predictit");
        assert_eq!(offs[0].event_id_raw, "7456");
        assert_eq!(offs[0].selection_id_raw, "1001");
        assert!((offs[0].price_decimal - 2.0).abs() < 1e-6);
    }
}
