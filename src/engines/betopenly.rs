//! Book Engine #8 (Pure Rust Async HTTP/2): BetOpenly Peer-to-Peer Exchange (Uncached <5s + Live $ Limits!).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::{DateTime, Utc};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const BO_URLS: &[&str] = &[
    "https://api.betopenly.com/v1/bets/livefeed",
    "https://api.betopenly.com/v1/bets/fill-instantly/livefeed",
];

fn infer_sport_from_league(league: &str) -> &'static str {
    let u = league.to_ascii_uppercase();
    if u.contains("NFL") || u.contains("NCAAF") || u.contains("CFB") {
        "football"
    } else if u.contains("NBA") || u.contains("NCAAB") || u.contains("CBB") || u.contains("WNBA") {
        "basketball"
    } else if u.contains("NHL") || u.contains("HOCKEY") {
        "hockey"
    } else if u.contains("MLB") || u.contains("BASEBALL") {
        "baseball"
    } else if u.contains("UFC") || u.contains("MMA") {
        "mma"
    } else if u.contains("ATP") || u.contains("WTA") || u.contains("TENNIS") {
        "tennis"
    } else if u.contains("EFL") || u.contains("EPL") || u.contains("UEFA") || u.contains("MLS") || u.contains("SOCCER") || u.contains("LIGA") || u.contains("SERIE") || u.contains("BUNDESLIGA") {
        "soccer"
    } else {
        "other"
    }
}

fn parse_betopenly_list(items: &[Value], observed_ms: i64) -> Vec<CanonicalOffer> {
    let mut offers = Vec::new();
    for item in items {
        let Some(details) = item.get("details").and_then(|v| v.as_array()) else { continue };
        // Single-leg P2P bets only (skip multi-leg parlays for clean cross-book marriage)
        if details.len() != 1 {
            continue;
        }
        let d = &details[0];
        let bet_id = item.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let avail_wager = item
            .pointer("/amountAvailable/toWager")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|&x| x > 0.0);
        let dec = d
            .get("decimalOdds")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| d.get("decimalOdds").and_then(|v| v.as_f64()))
            .unwrap_or(0.0);
        if dec <= 1.0001 {
            continue;
        }
        let amer = d
            .get("odds")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<i32>().ok())
            .or_else(|| decimal_to_american(dec));

        let league = d.get("league").and_then(|v| v.as_str()).unwrap_or("Other").to_string();
        let sp = norm_sport(infer_sport_from_league(&league));
        let ev_id = d.get("eventId").and_then(|v| v.as_str()).unwrap_or(&bet_id).to_string();
        let ev_name = d.get("eventName").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let (away, home) = split_matchup(&ev_name);
        let start_iso = d
            .get("startDate")
            .and_then(|v| v.as_i64())
            .and_then(|ts| DateTime::<Utc>::from_timestamp(ts, 0))
            .map(|dt| dt.to_rfc3339())
            .unwrap_or_default();
        let is_live = item.get("live").and_then(|v| v.as_bool()).unwrap_or(false);

        let raw_bt = d.get("betType").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let prop_name = d.get("propDisplayName").or_else(|| d.get("propName")).and_then(|v| v.as_str()).unwrap_or("");
        let raw_mname = if !prop_name.is_empty() { prop_name.to_string() } else { raw_bt.clone() };
        let (fam, period) = classify_market_family(&raw_bt, &raw_mname);
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let line_str = d.get("line").and_then(|v| v.as_str()).unwrap_or("");
        let hcp = line_str.parse::<f64>().ok();
        let sel_raw = d
            .get("teamName")
            .or_else(|| d.get("displayName"))
            .or_else(|| d.get("propName"))
            .and_then(|v| v.as_str())
            .unwrap_or(line_str)
            .trim()
            .to_string();

        let subject = if matches!(fam.as_str(), "total" | "alt_total") {
            "game".to_string()
        } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
            norm_team(&sel_raw)
        } else {
            let n = norm_text(&sel_raw);
            if n.is_empty() { "game".to_string() } else { n }
        };
        let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);

        offers.push(CanonicalOffer {
            book: "betopenly".to_string(),
            sport: sp,
            league,
            event_id_raw: ev_id,
            event_name: ev_name,
            away_team: away,
            home_team: home,
            start_time_utc: start_iso,
            is_live,
            market_id_raw: bet_id.clone(),
            raw_market_type: raw_bt,
            raw_market_name: raw_mname,
            canonical_event_key: ev_key,
            canonical_market_family: fam,
            period,
            subject,
            canonical_predicate: pred,
            equiv_mode: eq_mode,
            settlement_rule: "p2p_1pct_pot".to_string(),
            selection_id_raw: bet_id,
            selection_raw: sel_raw,
            handicap: hcp,
            price_decimal: (dec * 10000.0).round() / 10000.0,
            price_american: amer,
            limit_usd: avail_wager.map(|x| (x * 100.0).round() / 100.0),
            observed_at_ms: observed_ms,
        });
    }
    offers
}

pub async fn scrape_betopenly(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    let futs = BO_URLS.iter().map(|&u| {
        let c = client.clone();
        async move {
            let resp = c.get(u).send().await?.error_for_status()?;
            let bs = resp.bytes().await?;
            let len = bs.len();
            let items: Vec<Value> = serde_json::from_slice(&bs)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((items, len))
        }
    });
    let results = futures::future::join_all(futs).await;
    for r in results {
        match r {
            Ok((items, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                for o in parse_betopenly_list(&items, observed_ms) {
                    all_offers.insert(o.market_id_raw.clone(), o);
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("betopenly", &*e);
            }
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
            book: "betopenly".to_string(),
            engine: "betopenly_p2p".to_string(),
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
