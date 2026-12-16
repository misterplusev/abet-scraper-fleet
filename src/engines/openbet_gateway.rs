//! Shared-Oddsmaker Async HTTP/2 Rust Engine: OPENBET / ENTAIN GATEWAY V3 (`openbet_gateway_v3_matches_v1`).
//!
//! Proven identical wire schema across 2 live brands in OC-W11-1 (`~300ms`, Moneyline/Spread/Total + alt lines via `hcp`):
//!   - `livescorebet` (`https://gateway-uk.livescorebet.com/sportsbook/gateway`)
//!   - `virginbet`    (`https://gateway.virginbet.com/sportsbook/gateway`)

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, CanonicalOffer,
};

#[derive(Debug, Clone)]
pub struct OpenBetGatewayBrand {
    pub book_name: &'static str,
    pub base_url: &'static str,
    pub origin: &'static str,
    pub referer: &'static str,
}

pub const OPENBET_GATEWAY_BRANDS: &[OpenBetGatewayBrand] = &[
    OpenBetGatewayBrand {
        book_name: "livescorebet",
        base_url: "https://gateway-uk.livescorebet.com/sportsbook/gateway",
        origin: "https://www.livescorebet.com",
        referer: "https://www.livescorebet.com/",
    },
    OpenBetGatewayBrand {
        book_name: "virginbet",
        base_url: "https://gateway.virginbet.com/sportsbook/gateway",
        origin: "https://www.virginbet.com",
        referer: "https://www.virginbet.com/",
    },
];

// Core SportCategoryIds observed on LiveScore Bet / Virgin Bet Gateway v3
const GATEWAY_SPORT_CATS: &[(&str, &str)] = &[
    ("SBTC1_1", "soccer"),
    ("SBTC1_2", "basketball"),
    ("SBTC1_3", "tennis"),
    ("SBTC1_4", "football"),
    ("SBTC1_6", "hockey"),
    ("SBTC1_7", "baseball"),
];

fn normalize_gateway_start_time(raw: &str) -> String {
    let t = raw.trim();
    if t.len() == 19 && t.as_bytes()[10] == b' ' {
        format!("{}T{}Z", &t[..10], &t[11..])
    } else {
        t.to_string()
    }
}

fn parse_gateway_matches(book: &str, val: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(cats) = val.pointer("/events/categories").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut offers = Vec::new();

    for cat in cats {
        let Some(events) = cat.get("events").and_then(|v| v.as_array()) else { continue };
        for ev in events {
            if ev.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false) {
                continue;
            }
            let ev_id = ev.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let ev_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let start_iso = normalize_gateway_start_time(ev.get("startTime").and_then(|v| v.as_str()).unwrap_or(""));
            let is_live = ev.get("state").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("INPLAY");

            let mut home = String::new();
            let mut away = String::new();
            if let Some(parts) = ev.get("participants").and_then(|v| v.as_array()) {
                for p in parts {
                    let pname = p.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    match p.get("venueRole").and_then(|v| v.as_str()).unwrap_or("") {
                        "Home" => home = pname,
                        "Away" => away = pname,
                        _ => {}
                    }
                }
            }

            let mut sport_raw = default_sport.to_string();
            let mut league = default_sport.to_uppercase();
            if let Some(ecats) = ev.get("categories").and_then(|v| v.as_array()) {
                for ec in ecats {
                    let ctype = ec.get("type").and_then(|v| v.as_str()).unwrap_or("");
                    let cname = ec.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    if ctype == "Sport" && !cname.is_empty() {
                        sport_raw = cname.to_string();
                    } else if ctype == "Competition" && !cname.is_empty() {
                        league = cname.to_string();
                    }
                }
            }
            let sp = norm_sport(&sport_raw);
            let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

            let Some(mkts) = ev.get("markets").and_then(|v| v.as_array()) else { continue };
            for mkt in mkts {
                if mkt.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false) {
                    continue;
                }
                let mid = mkt.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let mname = mkt.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let mkind = mkt.get("marketKind").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let (fam, period) = match mkind.as_str() {
                    "TWO_WAY" => ("moneyline".to_string(), "full_game".to_string()),
                    "THREE_WAY" => ("moneyline_3way".to_string(), "full_game".to_string()),
                    "TWO_WAY_HANDICAP" => ("spread".to_string(), "full_game".to_string()),
                    "OVER_UNDER" => ("total".to_string(), "full_game".to_string()),
                    _ => classify_market_family(&mkind, &mname),
                };
                let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
                let rule = if fam == "moneyline_3way" {
                    "3way_reg"
                } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                    "reg_90m"
                } else {
                    "incl_ot"
                }
                .to_string();

                let Some(sels) = mkt.get("selections").and_then(|v| v.as_array()) else { continue };
                for sel in sels {
                    if sel.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false) {
                        continue;
                    }
                    let dec = sel
                        .get("odds")
                        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())))
                        .unwrap_or(0.0);
                    if dec <= 1.0001 {
                        continue;
                    }
                    let hcp = sel
                        .get("hcp")
                        .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()));

                    let sel_raw = sel.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let otype = sel.get("outcomeType").and_then(|v| v.as_str()).unwrap_or("");
                    let pred_text = match otype {
                        "OVER" => "Over".to_string(),
                        "UNDER" => "Under".to_string(),
                        "HOME" if !home.is_empty() => home.clone(),
                        "AWAY" if !away.is_empty() => away.clone(),
                        "DRAW" => "Draw".to_string(),
                        _ => sel_raw.clone(),
                    };

                    let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                        "game".to_string()
                    } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                        norm_team(&pred_text)
                    } else {
                        let n = norm_text(&pred_text);
                        if n.is_empty() { "game".to_string() } else { n }
                    };

                    let (pred, eq_mode) = parse_discrete_predicate(stat_name, &pred_text, hcp);

                    offers.push(CanonicalOffer {
                        book: book.to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live,
                        market_id_raw: mid.clone(),
                        raw_market_type: mkind.clone(),
                        raw_market_name: mname.clone(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: fam.clone(),
                        period: period.clone(),
                        subject,
                        canonical_predicate: pred,
                        equiv_mode: eq_mode,
                        settlement_rule: rule.clone(),
                        selection_id_raw: sel.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                        selection_raw: sel_raw,
                        handicap: hcp,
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

pub async fn scrape_openbet_gateway(client: &Client, brand: &OpenBetGatewayBrand) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    // Step 1: Discover active competitions per sport category
    let sport_targets: Vec<(String, String)> = GATEWAY_SPORT_CATS
        .iter()
        .map(|(id, sp)| ((*id).to_string(), (*sp).to_string()))
        .collect();

    let comp_results: Vec<_> = stream::iter(sport_targets)
        .map(|(cat_id, sp)| {
            let client = client.clone();
            let b = brand.clone();
            async move {
                let url = format!("{}/v3/view/sport/competitions?interval=ALL&lang=en-gb&sportcategoryid={cat_id}", b.base_url);
                let resp = client
                    .get(&url)
                    .header("Origin", b.origin)
                    .header("Referer", b.referer)
                    .header("Accept", "application/json, text/plain, */*")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let mut ids: Vec<(String, String)> = Vec::new();
                if let Some(comps) = val.get("competitions").and_then(|v| v.as_array()) {
                    for group in comps {
                        if let Some(childs) = group.get("childs").and_then(|v| v.as_array()) {
                            for ch in childs.iter().take(6) {
                                if let Some(cid) = ch.get("id").and_then(|v| v.as_str()) {
                                    ids.push((cid.to_string(), sp.clone()));
                                }
                            }
                        }
                    }
                }
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((ids, bs.len()))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut comp_ids: Vec<(String, String)> = Vec::new();
    let mut seen_cids: HashSet<String> = HashSet::new();
    for r in comp_results {
        http_reqs += 1;
        match r {
            Ok((ids, rb)) => {
                raw_bytes += rb;
                for (cid, sp) in ids {
                    if seen_cids.insert(cid.clone()) && comp_ids.len() < 24 {
                        comp_ids.push((cid, sp));
                    }
                }
            }
            Err(_) => errors += 1,
        }
    }

    // Step 2: Fetch matches + Moneyline/Spread/Total/Alt lines for top active competitions
    let match_results: Vec<_> = stream::iter(comp_ids)
        .map(|(cid, sp)| {
            let client = client.clone();
            let b = brand.clone();
            async move {
                let url = format!("{}/v3/view/events/matches?categoryid={cid}&interval=ALL&lang=en-gb", b.base_url);
                let resp = client
                    .get(&url)
                    .header("Origin", b.origin)
                    .header("Referer", b.referer)
                    .header("Accept", "application/json, text/plain, */*")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_gateway_matches(b.book_name, &val, &sp, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((offs, bs.len()))
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();
    for r in match_results {
        http_reqs += 1;
        match r {
            Ok((offs, rb)) => {
                raw_bytes += rb;
                for o in offs {
                    sports.insert(o.sport.clone());
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: brand.book_name.to_string(),
            engine: format!("openbet_gateway_v3({})", brand.book_name),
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
            offers_with_limit_usd: 0,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
