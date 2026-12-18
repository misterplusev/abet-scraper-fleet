//! High-Speed Async HTTP/2 Rust Engine: SMARKETS EXCHANGE (`api.smarkets.com`).
//!
//! Uses Smarkets' unauthenticated public exchange API:
//!   1. `GET /x0/events/` across sports domains (single_event, upcoming)
//!   2. `GET /v3/events/{ids}/markets/?jurisdiction=IGC`
//!   3. `GET /v3/markets/{ids}/contracts/?jurisdiction=IGC`
//!   4. `GET /v3/contracts/{ids}/recent_trades/` (basis-points implied prob: `10000.0 / price`)
//! Tagged `settlement_rule = "exchange_binary"` (`smarkets_exchange`).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const SMARKETS_DOMAINS: &[(&str, &str)] = &[
    ("american_football", "football"),
    ("basketball", "basketball"),
    ("ice_hockey", "hockey"),
    ("baseball", "baseball"),
    ("football", "soccer"),
];

#[derive(Clone)]
struct SmEvent {
    id: String,
    name: String,
    sport: String,
    league: String,
    start_iso: String,
    away: String,
    home: String,
    is_live: bool,
}

fn infer_league_from_slug(slug: &str, domain: &str) -> String {
    let s = slug.to_ascii_lowercase();
    if s.contains("/nfl/") { return "NFL".to_string(); }
    if s.contains("/nba/") { return "NBA".to_string(); }
    if s.contains("/nhl/") { return "NHL".to_string(); }
    if s.contains("/mlb/") { return "MLB".to_string(); }
    if s.contains("ncaa") && domain == "basketball" { return "NCAAB".to_string(); }
    if s.contains("ncaa") && domain == "american_football" { return "NCAAF".to_string(); }
    if s.contains("premier-league") { return "EPL".to_string(); }
    if s.contains("champions-league") { return "UCL".to_string(); }
    domain.to_uppercase()
}

fn extract_signed_num(s: &str) -> Option<f64> {
    for tok in s.split_whitespace() {
        let clean = tok.trim_matches(|c: char| !c.is_ascii_digit() && c != '.' && c != '+' && c != '-');
        if clean.is_empty() { continue; }
        if clean.starts_with('+') || clean.starts_with('-') || clean.contains('.') {
            if let Ok(v) = clean.parse::<f64>() {
                return Some(v);
            }
        }
    }
    None
}

pub async fn scrape_smarkets(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    // 1. Discover upcoming single events across domains in parallel
    let dom_targets: Vec<(String, String)> = SMARKETS_DOMAINS
        .iter()
        .map(|(d, sp)| ((*d).to_string(), (*sp).to_string()))
        .collect();

    let ev_batches: Vec<_> = stream::iter(dom_targets)
        .map(|(dom, sp)| {
            let client = client.clone();
            async move {
                let url = format!(
                    "https://api.smarkets.com/x0/events/?platform=exchange&with_new_type=true&type_domain={dom}&type_scope=single_event&state=upcoming&limit=40"
                );
                let resp = client
                    .get(&url)
                    .header("smk-source", "exchange_web")
                    .header("Referer", "https://smarkets.com/")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let mut evs = Vec::new();
                if let Some(arr) = val.get("events").and_then(|v| v.as_array()) {
                    for e in arr {
                        let id = e.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        if id.is_empty() { continue; }
                        let name = e.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        let slug = e.get("full_slug").and_then(|v| v.as_str()).unwrap_or("");
                        let start_iso = e.get("start_datetime").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        let is_live = e.get("state").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("live");
                        let (away, home) = split_matchup(&name);
                        evs.push(SmEvent {
                            id,
                            name,
                            sport: norm_sport(&sp),
                            league: infer_league_from_slug(slug, &dom),
                            start_iso,
                            away,
                            home,
                            is_live,
                        });
                    }
                }
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((evs, bs.len()))
            }
        })
        .buffer_unordered(5)
        .collect()
        .await;

    let mut events_map: HashMap<String, SmEvent> = HashMap::new();
    for r in ev_batches {
        http_reqs += 1;
        match r {
            Ok((evs, rb)) => {
                raw_bytes += rb;
                for e in evs {
                    events_map.insert(e.id.clone(), e);
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("smarkets", &*e);
            }
        }
    }

    // 2. Fetch markets for discovered events (batched comma-separated event IDs)
    let ev_ids: Vec<String> = events_map.keys().take(60).cloned().collect();
    let ev_chunks: Vec<String> = ev_ids.chunks(15).map(|c| c.join(",")).collect();
    let mkt_batches: Vec<_> = stream::iter(ev_chunks)
        .map(|chunk| {
            let client = client.clone();
            async move {
                let url = format!("https://api.smarkets.com/v3/events/{chunk}/markets/?jurisdiction=IGC");
                let resp = client.get(&url).header("smk-source", "exchange_web").send().await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let mkts = val.get("markets").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((mkts, bs.len()))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut markets_map: HashMap<String, Value> = HashMap::new();
    for r in mkt_batches {
        http_reqs += 1;
        match r {
            Ok((mkts, rb)) => {
                raw_bytes += rb;
                for m in mkts {
                    let state = m.get("state").and_then(|v| v.as_str()).unwrap_or("");
                    if state != "open" && state != "new" { continue; }
                    if let Some(mid) = m.get("id").and_then(|v| v.as_str()) {
                        markets_map.insert(mid.to_string(), m);
                    }
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("smarkets", &*e);
            }
        }
    }

    // 3. Fetch contracts for open markets (batched 35 per request)
    let mkt_ids: Vec<String> = markets_map.keys().take(180).cloned().collect();
    let mkt_chunks: Vec<String> = mkt_ids.chunks(35).map(|c| c.join(",")).collect();
    let ctr_batches: Vec<_> = stream::iter(mkt_chunks.clone())
        .map(|chunk| {
            let client = client.clone();
            async move {
                let url = format!("https://api.smarkets.com/v3/markets/{chunk}/contracts/?jurisdiction=IGC");
                let resp = client.get(&url).header("smk-source", "exchange_web").send().await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let ctrs = val.get("contracts").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((ctrs, bs.len()))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut contracts: Vec<Value> = Vec::new();
    for r in ctr_batches {
        http_reqs += 1;
        match r {
            Ok((ctrs, rb)) => {
                raw_bytes += rb;
                contracts.extend(ctrs);
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("smarkets", &*e);
            }
        }
    }

    // 4. Fetch live orderbook quotes (/v3/markets/{ids}/quotes/) in batches of 35 markets!
    // Each contract returns {"bids": [...], "offers": [{"price": bp, "quantity": payout_x10000}]}
    // Crossing `offers[0]` is the live backable ask price (`10000.0 / price`) + live USD/GBP stake liquidity!
    let quote_batches: Vec<_> = stream::iter(mkt_chunks)
        .map(|chunk| {
            let client = client.clone();
            async move {
                let url = format!("https://api.smarkets.com/v3/markets/{chunk}/quotes/");
                let resp = client.get(&url).header("smk-source", "exchange_web").send().await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((val, bs.len()))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    // contract_id -> (best_back_bp, stake_limit_approx)
    let mut live_quotes: HashMap<String, (f64, Option<f64>)> = HashMap::new();
    for r in quote_batches {
        http_reqs += 1;
        match r {
            Ok((val, rb)) => {
                raw_bytes += rb;
                if let Some(obj) = val.as_object() {
                    for (cid, q) in obj {
                        let best = q
                            .get("offers")
                            .and_then(|v| v.as_array())
                            .and_then(|arr| arr.first())
                            .or_else(|| q.get("bids").and_then(|v| v.as_array()).and_then(|arr| arr.first()));
                        if let Some(lvl) = best {
                            let bp = lvl.get("price").and_then(|v| v.as_f64()).unwrap_or(0.0);
                            if bp > 10.0 && bp < 9990.0 {
                                let qty = lvl.get("quantity").and_then(|v| v.as_f64()).unwrap_or(0.0);
                                let stake = if qty > 0.0 {
                                    Some((((qty / 10000.0) * (bp / 10000.0)) * 100.0).round() / 100.0)
                                } else {
                                    None
                                };
                                live_quotes.insert(cid.clone(), (bp, stake));
                            }
                        }
                    }
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("smarkets", &*e);
            }
        }
    }

    // 5. Emit canonical offers
    let mut offers: Vec<CanonicalOffer> = Vec::new();
    let mut sports: HashSet<String> = HashSet::new();
    let mut leagues: HashSet<String> = HashSet::new();
    let mut seen_events: HashSet<String> = HashSet::new();

    for c in &contracts {
        let cid = c.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let Some((bp, lim)) = live_quotes.get(cid) else { continue };
        let dec = 10000.0 / *bp;
        if !dec.is_finite() || dec <= 1.0001 { continue; }

        let mid = c.get("market_id").and_then(|v| v.as_str()).unwrap_or("");
        let Some(mkt) = markets_map.get(mid) else { continue };
        let eid = mkt.get("event_id").and_then(|v| v.as_str()).unwrap_or("");
        let Some(ev) = events_map.get(eid) else { continue };

        let raw_mname = mkt.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let raw_mtype = mkt.pointer("/market_type/name").and_then(|v| v.as_str()).unwrap_or(&raw_mname).to_string();
        let (fam, period) = classify_market_family(&raw_mtype, &raw_mname);
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

        let sel_raw = c.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let hcp = mkt
            .pointer("/market_type/param")
            .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()))
            .or_else(|| extract_signed_num(&sel_raw))
            .or_else(|| extract_signed_num(&raw_mname));

        let subject = if matches!(fam.as_str(), "total" | "alt_total") {
            "game".to_string()
        } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
            norm_team(&sel_raw)
        } else {
            let n = norm_text(&sel_raw);
            if n.is_empty() { "game".to_string() } else { n }
        };

        let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);
        let ev_key = canonical_event_key(&ev.sport, &ev.away, &ev.home, &ev.start_iso);

        sports.insert(ev.sport.clone());
        leagues.insert(ev.league.clone());
        seen_events.insert(ev.id.clone());

        offers.push(CanonicalOffer {
            book: "smarkets".to_string(),
            sport: ev.sport.clone(),
            league: ev.league.clone(),
            event_id_raw: ev.id.clone(),
            event_name: ev.name.clone(),
            away_team: ev.away.clone(),
            home_team: ev.home.clone(),
            start_time_utc: ev.start_iso.clone(),
            is_live: ev.is_live,
            market_id_raw: mid.to_string(),
            raw_market_type: raw_mtype,
            raw_market_name: raw_mname,
            canonical_event_key: ev_key,
            canonical_market_family: fam,
            period,
            subject,
            canonical_predicate: pred,
            equiv_mode: eq_mode,
            settlement_rule: "exchange_binary".to_string(),
            selection_id_raw: cid.to_string(),
            selection_raw: sel_raw,
            handicap: hcp,
            price_decimal: (dec * 10000.0).round() / 10000.0,
            price_american: decimal_to_american(dec),
            limit_usd: *lim,
            observed_at_ms: observed_ms,
        });
    }

    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let lim_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "smarkets".to_string(),
            engine: "smarkets_v3_exchange".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: Some(events_map.len()),
            captured_events: seen_events.len(),
            completeness_pct: if events_map.is_empty() { 0.0 } else { ((seen_events.len() as f64 / events_map.len() as f64) * 1000.0).round() / 10.0 },
            total_offers: offers.len(),
            prop_offers: offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count(),
            discrete_equiv_offers: offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count(),
            offers_with_limit_usd: lim_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
