//! Exchange Engine (Pure Rust Async HTTP/2): Gemini Prediction Markets (`gemini_pm_rest`).
//!
//! Verified in OC-W12-4:
//!   `GET https://api.gemini.com/v1/prediction-markets/events?status=active`
//!   Public unauthenticated JSON with contracts[] carrying `prices.{buy,sell,bestBid,bestAsk,lastTradePrice}`
//!   as decimal strings in `0..1`. Prices are parsed verbatim without distorting upstream probability quotes.

use std::collections::HashSet;
use std::time::Instant;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_error, note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, json_id_str, norm_sport, norm_team, norm_text,
    CanonicalOffer,
};

const GEMINI_PM_URL: &str = "https://api.gemini.com/v1/prediction-markets/events?status=active";

fn parse_prob_str(v: Option<&Value>) -> Option<f64> {
    let p = match v {
        Some(Value::String(s)) => s.trim().parse::<f64>().ok()?,
        Some(Value::Number(n)) => n.as_f64()?,
        _ => return None,
    };
    if p.is_finite() && p > 0.005 && p < 0.995 {
        Some(p)
    } else {
        None
    }
}

pub fn parse_gemini_events(val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let events_opt = val
        .get("data")
        .and_then(|v| v.as_array())
        .or_else(|| val.get("events").and_then(|v| v.as_array()))
        .or_else(|| val.as_array());
    let Some(events) = events_opt else {
        return Vec::new();
    };

    let mut offers = Vec::new();
    for ev in events {
        let ev_id = json_id_str(ev.get("id"));
        if ev_id.is_empty() {
            continue;
        }
        let title = ev.get("title").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let category = ev.get("category").and_then(|v| v.as_str()).unwrap_or("prediction").trim();
        let subcat = ev.get("subcategory").and_then(|v| v.as_str()).unwrap_or(category).trim();
        let sp = norm_sport(if !subcat.is_empty() { subcat } else { category });
        let league = if !subcat.is_empty() { subcat.to_uppercase() } else { category.to_uppercase() };
        let start_iso = ev
            .get("startTime")
            .or_else(|| ev.get("expiryDate"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let is_live = ev.get("isLive").and_then(|v| v.as_bool()).unwrap_or(false);

        let mut home = String::new();
        let mut away = String::new();
        if let Some(parts) = ev.get("participants").and_then(|v| v.as_array()) {
            for p in parts {
                let name = p.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
                let side = p.get("side").and_then(|v| v.as_str()).unwrap_or("").to_ascii_lowercase();
                if side == "home" && !name.is_empty() {
                    home = name.to_string();
                } else if side == "away" && !name.is_empty() {
                    away = name.to_string();
                }
            }
        }
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);
        let ev_name = if !away.is_empty() && !home.is_empty() {
            format!("{away} @ {home}")
        } else if !title.is_empty() {
            title.clone()
        } else {
            ev_id.clone()
        };

        let Some(contracts) = ev.get("contracts").and_then(|v| v.as_array()) else {
            continue;
        };
        for c in contracts {
            let cid = json_id_str(c.get("id"));
            if cid.is_empty() {
                continue;
            }
            let status = c.get("status").and_then(|v| v.as_str()).unwrap_or("active");
            if !status.eq_ignore_ascii_case("active") && !status.eq_ignore_ascii_case("open") {
                continue;
            }
            let label = c
                .get("label")
                .or_else(|| c.get("ticker"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if label.is_empty() {
                continue;
            }
            let prices = match c.get("prices") {
                Some(p) => p,
                None => continue,
            };
            let p_yes = parse_prob_str(prices.pointer("/buy/yes"))
                .or_else(|| parse_prob_str(prices.get("bestAsk")))
                .or_else(|| parse_prob_str(prices.get("lastTradePrice")));
            let Some(prob) = p_yes else {
                continue;
            };
            let dec = 1.0 / prob;
            if !dec.is_finite() || dec <= 1.0001 {
                continue;
            }
            let vol = c
                .get("volume")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()))
                .filter(|x| x.is_finite() && *x > 0.0);

            let is_two_team_ml = !home.is_empty() && !away.is_empty() && contracts.len() == 2;
            let fam = if is_two_team_ml { "moneyline" } else { "exchange_binary" };
            let pred = if is_two_team_ml {
                format!("WIN:{}", norm_team(&label))
            } else {
                format!("SEL:{}", norm_text(&label))
            };

            offers.push(CanonicalOffer {
                book: "gemini_predictions".to_string(),
                sport: sp.clone(),
                league: league.clone(),
                event_id_raw: ev_id.clone(),
                event_name: ev_name.clone(),
                away_team: away.clone(),
                home_team: home.clone(),
                start_time_utc: start_iso.clone(),
                is_live,
                market_id_raw: cid.clone(),
                raw_market_type: "gemini_pm_rest".to_string(),
                raw_market_name: format!("{title} (raw_p={prob:.4})"),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: fam.to_string(),
                period: "full_game".to_string(),
                subject: if is_two_team_ml { norm_team(&label) } else { norm_text(&label) },
                canonical_predicate: pred,
                equiv_mode: "exact".to_string(),
                settlement_rule: "exchange_binary".to_string(),
                selection_raw: label,
                selection_id_raw: cid,
                handicap: None,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: decimal_to_american(dec),
                limit_usd: vol.map(|x| (x * 100.0).round() / 100.0),
                observed_at_ms: observed_ms,
            });
        }
    }
    offers
}

pub async fn scrape_gemini(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;

    let offers = match client
        .get(GEMINI_PM_URL)
        .header("Accept", "application/json")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(b) => {
                raw_bytes = b.len();
                match serde_json::from_slice::<Value>(&b) {
                    Ok(v) => parse_gemini_events(&v, observed_ms),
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
            note_error("gemini_predictions", &format!("HTTP {}", resp.status().as_u16()));
            Vec::new()
        }
        Err(e) => {
            errors += 1;
            note_fetch_error("gemini_predictions", &e);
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
            book: "gemini_predictions".to_string(),
            engine: "gemini".to_string(),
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
    fn test_gemini_prediction_markets_parser() {
        let sample = json!({
            "data": [{
                "id": "ev-gemi-1",
                "title": "San Francisco 49ers vs Los Angeles Chargers",
                "category": "Sports",
                "subcategory": "NFL",
                "startTime": "2026-12-18T01:15:00Z",
                "isLive": false,
                "participants": [
                    {"id": "p1", "name": "Los Angeles Chargers", "side": "home"},
                    {"id": "p2", "name": "San Francisco 49ers", "side": "away"}
                ],
                "contracts": [
                    {
                        "id": "ev-gemi-1-sf",
                        "label": "San Francisco 49ers",
                        "status": "active",
                        "prices": {"buy": {"yes": "0.60", "no": "0.42"}, "bestAsk": "0.60", "lastTradePrice": "0.59"}
                    },
                    {
                        "id": "ev-gemi-1-lac",
                        "label": "Los Angeles Chargers",
                        "status": "active",
                        "prices": {"buy": {"yes": "0.42", "no": "0.60"}, "bestAsk": "0.42"}
                    }
                ]
            }]
        });
        let offs = parse_gemini_events(&sample, 1797500000000);
        assert_eq!(offs.len(), 2);
        assert_eq!(offs[0].book, "gemini_predictions");
        assert_eq!(offs[0].canonical_market_family, "moneyline");
        assert_eq!(offs[0].selection_id_raw, "ev-gemi-1-sf");
        assert!((offs[0].price_decimal - 1.6667).abs() < 0.001);
    }
}
