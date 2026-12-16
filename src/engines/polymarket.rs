//! Book Engine #5 (Pure Rust Async HTTP/2): Polymarket Gamma Public Exchange (Sports + Prediction Markets).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const POLY_BASE: &str = "https://gamma-api.polymarket.com";

fn parse_json_str_array(val: Option<&Value>) -> Vec<String> {
    match val {
        Some(Value::Array(arr)) => arr.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect(),
        Some(Value::String(s)) => serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn parse_poly_events(events: &[Value], observed_ms: i64) -> Vec<CanonicalOffer> {
    let mut offers = Vec::new();

    for ev in events {
        let ev_id = ev.get("id").map(|v| v.to_string()).unwrap_or_default();
        let ev_title = ev.get("title").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let start_iso = ev
            .get("startDate")
            .or_else(|| ev.get("endDate"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        // Infer sport from tags or title
        let mut sport_raw = "prediction".to_string();
        let mut league = "Polymarket".to_string();
        if let Some(tags) = ev.get("tags").and_then(|v| v.as_array()) {
            for t in tags {
                let lbl = t.get("label").and_then(|v| v.as_str()).unwrap_or("");
                let low = lbl.to_ascii_lowercase();
                if matches!(low.as_str(), "nfl" | "nba" | "nhl" | "mlb" | "soccer" | "tennis" | "ufc" | "mma" | "golf" | "sports") {
                    sport_raw = lbl.to_string();
                    league = lbl.to_string();
                    break;
                }
            }
        }
        let sp = norm_sport(&sport_raw);
        let (away, home) = split_matchup(&ev_title);
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let Some(markets) = ev.get("markets").and_then(|v| v.as_array()) else {
            continue;
        };

        for m in markets {
            if m.get("closed").and_then(|v| v.as_bool()).unwrap_or(false) {
                continue;
            }
            let mid = m.get("id").map(|v| v.to_string()).unwrap_or_default();
            let q = m.get("question").and_then(|v| v.as_str()).unwrap_or(&ev_title).to_string();
            let outcomes = parse_json_str_array(m.get("outcomes"));
            let prices = parse_json_str_array(m.get("outcomePrices"));
            if outcomes.len() != prices.len() || outcomes.is_empty() {
                continue;
            }
            let liq = m
                .get("liquidityNum")
                .and_then(|v| v.as_f64())
                .or_else(|| m.get("volumeNum").and_then(|v| v.as_f64()))
                .map(|x| (x * 100.0).round() / 100.0);

            let (fam, period) = classify_market_family("POLYMARKET", &q);
            let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

            for (out_name, p_str) in outcomes.into_iter().zip(prices.into_iter()) {
                let Ok(prob) = p_str.parse::<f64>() else { continue };
                if prob <= 0.005 || prob >= 0.995 {
                    continue;
                }
                let dec = 1.0 / prob;
                if dec <= 1.0001 {
                    continue;
                }

                let subject = if matches!(fam.as_str(), "moneyline" | "moneyline_3way") {
                    norm_team(&out_name)
                } else {
                    let n = norm_text(&out_name);
                    if n.is_empty() { "game".to_string() } else { n }
                };
                let (pred, eq_mode) = parse_discrete_predicate(stat_name, &out_name, None);

                offers.push(CanonicalOffer {
                    book: "polymarket".to_string(),
                    sport: sp.clone(),
                    league: league.clone(),
                    event_id_raw: ev_id.clone(),
                    event_name: ev_title.clone(),
                    away_team: away.clone(),
                    home_team: home.clone(),
                    start_time_utc: start_iso.clone(),
                    is_live: false,
                    market_id_raw: mid.clone(),
                    raw_market_type: "POLYMARKET_GAMMA".to_string(),
                    raw_market_name: q.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject,
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: "exchange_binary".to_string(),
                    selection_id_raw: format!("{mid}:{out_name}"),
                    selection_raw: out_name,
                    handicap: None,
                    price_decimal: (dec * 10000.0).round() / 10000.0,
                    price_american: decimal_to_american(dec),
                    limit_usd: liq,
                    observed_at_ms: observed_ms,
                });
            }
        }
    }
    offers
}

pub async fn scrape_polymarket(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let urls = vec![
        format!("{POLY_BASE}/events?active=true&closed=false&tag_slug=sports&limit=100&offset=0"),
        format!("{POLY_BASE}/events?active=true&closed=false&tag_slug=sports&limit=100&offset=100"),
        format!("{POLY_BASE}/events?active=true&closed=false&tag_slug=nba&limit=100&offset=0"),
        format!("{POLY_BASE}/events?active=true&closed=false&tag_slug=nfl&limit=100&offset=0"),
        format!("{POLY_BASE}/events?active=true&closed=false&tag_slug=nhl&limit=100&offset=0"),
        format!("{POLY_BASE}/events?active=true&closed=false&order=volume24hr&ascending=false&limit=100&offset=0"),
    ];

    let results: Vec<_> = stream::iter(urls)
        .map(|u| {
            let client = client.clone();
            async move {
                let resp = client.get(&u).send().await?;
                let bs = resp.bytes().await?;
                let len = bs.len();
                let evs: Vec<Value> = serde_json::from_slice(&bs)?;
                let offs = parse_poly_events(&evs, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((offs, len))
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    for r in results {
        match r {
            Ok((offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                for o in offs {
                    all_offers.insert(format!("{}:{}", o.market_id_raw, o.selection_raw), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let sports: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "polymarket".to_string(),
            engine: "polymarket_gamma".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: 100.0,
            total_offers: offers.len(),
            prop_offers: offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count(),
            discrete_equiv_offers: offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count(),
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
