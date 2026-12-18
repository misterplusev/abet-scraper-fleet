//! Exhaustive Async HTTP/2 Rust Engine: NOVIG EXCHANGE OFFICIAL PUBLIC v3 CATALOG (`api.novig.us/v3/public/catalog`).
//!
//! Architecture truth (verified from Novig web app + `auto-arb/nibbler/novig_feed.py` & `venue_novig.py`):
//!   - Novig does NOT expose an unauthenticated market-data WebSocket (`v1/graphql` is Hasura allowlist-gated
//!     and official `NovigExecClient` also uses REST). The official exhaustive public feed is:
//!       1. `GET /v3/public/catalog/events?limit=500[&after=<cursor>]`   (ALL sports, ALL leagues)
//!       2. `GET /v3/public/catalog/markets?limit=500[&after=<cursor>]`  (ALL open ML/Spread/Total/Alts/Props/Futures)
//!   - Every market listing ALREADY carries `outcomes[].bid = {price, qty}`.
//!   - In a 2-outcome market, outcome A's buyable ASK = `1.0 - B.bid.price`, with USD liquidity:
//!       `limit_usd = ask * B.bid.qty * 0.01` (`qty` is in hundredths of a $1.00 contract).
//!   - Polite cursor pacing + 429 retry backoff prevents rate-limiting while capturing the ENTIRE board!

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const NOVIG_V3_BASE: &str = "https://api.novig.us/v3/public/catalog";

#[derive(Clone)]
struct NovigEvent {
    id: String,
    name: String,
    sport: String,
    league: String,
    start_iso: String,
    away: String,
    home: String,
    is_live: bool,
}

fn ms_to_iso(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

fn extract_trailing_line(s: &str) -> Option<f64> {
    let tok = s.split_whitespace().last()?;
    if tok.starts_with('+') || tok.starts_with('-') || tok.contains('.') {
        tok.parse::<f64>().ok()
    } else {
        None
    }
}

/// Computes buyable decimal odds + USD depth for a 2-outcome Novig market from resting bids.
/// In a 2-outcome market, buying A crosses resting bids on B at `ask_A = 1.0 - bid_B.price`,
/// with USD cost depth = `ask_A * bid_B.qty * 0.01`.
pub fn novig_complement_ask(other_bid_price: Option<f64>, other_bid_qty: Option<f64>) -> (Option<f64>, Option<f64>) {
    let Some(bp) = other_bid_price else { return (None, None) };
    let ask = 1.0 - bp;
    if ask <= 0.002 || ask >= 0.998 {
        return (None, None);
    }
    let dec = 1.0 / ask;
    let lim = other_bid_qty.and_then(|q| {
        let usd = ask * q * 0.01;
        if usd >= 0.50 { Some((usd * 100.0).round() / 100.0) } else { None }
    });
    (Some(dec), lim)
}

async fn fetch_catalog_pages(
    client: &Client,
    path: &str,
    max_pages: usize,
) -> (Vec<Value>, usize, usize, usize) {
    let mut items: Vec<Value> = Vec::new();
    let mut after: Option<String> = None;
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    for page_idx in 0..max_pages {
        if page_idx > 0 {
            tokio::time::sleep(Duration::from_millis(180)).await;
        }
        let url = match &after {
            Some(cur) => format!("{NOVIG_V3_BASE}{path}?limit=500&after={cur}"),
            None => format!("{NOVIG_V3_BASE}{path}?limit=500"),
        };

        let mut page_ok = false;
        for attempt in 0..3u64 {
            http_reqs += 1;
            match client
                .get(&url)
                .header("Accept", "application/json")
                .header("Origin", "https://novig.com")
                .header("Referer", "https://novig.com/")
                .send()
                .await
            {
                Ok(resp) if resp.status().as_u16() == 429 => {
                    crate::engines::note_error("novig", "HTTP 429");
                    tokio::time::sleep(Duration::from_millis(1200 * (attempt + 1))).await;
                    continue;
                }
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(bs) = resp.bytes().await {
                        raw_bytes += bs.len();
                        if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                            if let Some(arr) = val.get("items").and_then(|v| v.as_array()) {
                                items.extend(arr.iter().cloned());
                            }
                            after = val
                                .get("next")
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                                .map(|s| s.to_string());
                            page_ok = true;
                        }
                    }
                    break;
                }
                _ => break,
            }
        }
        if !page_ok {
            errors += 1;
            break;
        }
        if after.is_none() {
            break;
        }
    }
    (items, raw_bytes, http_reqs, errors)
}

pub async fn scrape_novig(client: &Client, max_market_pages: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let (ev_items, rb1, rq1, err1) = fetch_catalog_pages(client, "/events", 10).await;
    let (mkt_items, rb2, rq2, err2) = fetch_catalog_pages(client, "/markets", max_market_pages).await;

    let raw_bytes = rb1 + rb2;
    let http_reqs = rq1 + rq2;
    let errors = err1 + err2;

    let mut events_map: HashMap<String, NovigEvent> = HashMap::with_capacity(ev_items.len());
    for e in &ev_items {
        let eid = e.get("eventId").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if eid.is_empty() { continue; }
        let desc = e.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let sport_raw = e.get("sport").and_then(|v| v.as_str()).unwrap_or("");
        let league = e.get("league").and_then(|v| v.as_str()).unwrap_or(sport_raw).to_string();
        let sp = norm_sport(if sport_raw.is_empty() { &league } else { sport_raw });
        let start_iso = e.get("startsTs").and_then(|v| v.as_i64()).map(ms_to_iso).unwrap_or_default();
        let is_live = e.get("status").and_then(|v| v.as_str()).unwrap_or("") == "OPEN_INGAME";
        let (away, home) = split_matchup(&desc);
        events_map.insert(
            eid.clone(),
            NovigEvent { id: eid, name: desc, sport: sp, league, start_iso, away, home, is_live },
        );
    }

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    for m in &mkt_items {
        if !m.get("status").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("OPEN") {
            continue;
        }
        let mid = m.get("marketId").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let eid = m.get("eventId").and_then(|v| v.as_str()).unwrap_or("");
        let Some(ev) = events_map.get(eid) else { continue };
        let Some(outcomes) = m.get("outcomes").and_then(|v| v.as_array()) else { continue };
        if outcomes.is_empty() { continue; }

        let mtype = m.get("marketType").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let mdesc = m.get("description").and_then(|v| v.as_str()).unwrap_or(&mtype).to_string();
        let strike = m
            .get("strike")
            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));

        let (fam, period) = match mtype.as_str() {
            "MONEY" => ("moneyline".to_string(), "full_game".to_string()),
            "SPREAD" => ("spread".to_string(), "full_game".to_string()),
            "TOTAL" => ("total".to_string(), "full_game".to_string()),
            _ => classify_market_family(&mtype, &mdesc),
        };
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
        let ev_key = canonical_event_key(&ev.sport, &ev.away, &ev.home, &ev.start_iso);

        // Extract resting bids for every outcome so 2-outcome markets compute true complement ASK!
        let bids: Vec<(Option<f64>, Option<f64>)> = outcomes
            .iter()
            .map(|o| {
                let b = o.get("bid");
                let bp = b.and_then(|x| x.get("price")).and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));
                let bq = b.and_then(|x| x.get("qty")).and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));
                (bp, bq)
            })
            .collect();

        for (idx, out) in outcomes.iter().enumerate() {
            let oid = out.get("outcomeId").and_then(|v| v.as_str()).unwrap_or("");
            let sel_raw = out.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
            if sel_raw.is_empty() { continue; }

            let (dec_opt, lim_opt) = if outcomes.len() == 2 {
                let other = bids[1 - idx];
                let (ask_dec, ask_lim) = novig_complement_ask(other.0, other.1);
                if ask_dec.is_some() {
                    (ask_dec, ask_lim)
                } else {
                    // Fallback to own bid if complement side is empty
                    let own = bids[idx];
                    let d = own.0.filter(|&p| p > 0.002 && p < 0.998).map(|p| 1.0 / p);
                    let l = match (own.0, own.1) {
                        (Some(p), Some(q)) if p * q * 0.01 >= 0.5 => Some(((p * q * 0.01) * 100.0).round() / 100.0),
                        _ => None,
                    };
                    (d, l)
                }
            } else {
                let own = bids[idx];
                let d = own.0.filter(|&p| p > 0.002 && p < 0.998).map(|p| 1.0 / p);
                let l = match (own.0, own.1) {
                    (Some(p), Some(q)) if p * q * 0.01 >= 0.5 => Some(((p * q * 0.01) * 100.0).round() / 100.0),
                    _ => None,
                };
                (d, l)
            };

            let Some(dec) = dec_opt else { continue };
            let hcp = extract_trailing_line(&sel_raw).or(strike);
            let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                "game".to_string()
            } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                let cleaned = sel_raw.split_whitespace().take_while(|t| !t.starts_with('+') && !t.starts_with('-')).collect::<Vec<_>>().join(" ");
                norm_team(if cleaned.is_empty() { &sel_raw } else { &cleaned })
            } else {
                let n = norm_text(&sel_raw);
                if n.is_empty() { "game".to_string() } else { n }
            };
            let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);

            sports.insert(ev.sport.clone());
            all_offers.insert(
                format!("{mid}:{oid}"),
                CanonicalOffer {
                    book: "novig".to_string(),
                    sport: ev.sport.clone(),
                    league: ev.league.clone(),
                    event_id_raw: ev.id.clone(),
                    event_name: ev.name.clone(),
                    away_team: ev.away.clone(),
                    home_team: ev.home.clone(),
                    start_time_utc: ev.start_iso.clone(),
                    is_live: ev.is_live,
                    market_id_raw: mid.clone(),
                    raw_market_type: mtype.clone(),
                    raw_market_name: mdesc.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject,
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: "exchange_binary".to_string(),
                    selection_id_raw: oid.to_string(),
                    selection_raw: sel_raw,
                    handicap: hcp,
                    price_decimal: (dec * 10000.0).round() / 10000.0,
                    price_american: decimal_to_american(dec),
                    limit_usd: lim_opt,
                    observed_at_ms: observed_ms,
                },
            );
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let lim_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "novig".to_string(),
            engine: "novig_v3_catalog_clob".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: Some(events_map.len()),
            captured_events: events.len(),
            completeness_pct: if events_map.is_empty() { 0.0 } else { ((events.len() as f64 / events_map.len() as f64) * 1000.0).round() / 10.0 },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_novig_complement_ask_and_usd_depth() {
        // Resting bid on B at 0.40 for 50,000 hundredths ($500 payout) -> buyable ask on A is 0.60 (dec 1.6667), USD cost = 0.60 * 500 = $300
        let (dec, lim) = novig_complement_ask(Some(0.40), Some(50000.0));
        assert!((dec.unwrap() - (1.0 / 0.60)).abs() < 1e-6);
        assert!((lim.unwrap() - 300.0).abs() < 0.01);
    }
}
