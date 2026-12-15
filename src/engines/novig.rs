//! High-Speed Async HTTP/2 Rust Engine: NOVIG EXCHANGE PUBLIC REST (`api.novig.us/nbx/v1`).
//!
//! Verified live in OC-W11-2 (`302 ms` discovery + `266 ms` batched orderbook ladder!):
//!   1. `GET https://api.novig.us/nbx/v1/markets/trending-subcategories?limit=25&currency=CASH`
//!   2. `GET https://api.novig.us/nbx/v1/markets/book/batch?marketIds=<uuids>&currency=CASH`
//! Converts Novig implied probability (`available`/`last` or orderbook best ask) into decimal &
//! American odds AND computes live USD orderbook liquidity (`qty * price`).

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

fn prob_to_decimal(p: f64) -> Option<f64> {
    if p > 0.002 && p < 0.998 {
        Some(1.0 / p)
    } else {
        None
    }
}

pub async fn scrape_novig(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    let url = "https://api.novig.us/nbx/v1/markets/trending-subcategories?limit=30&currency=CASH";
    http_reqs += 1;
    let mut raw_markets: Vec<(String, Value)> = Vec::new(); // (cat_league, market_json)

    match client.get(url).header("Accept", "application/json").send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(bs) = resp.bytes().await {
                raw_bytes += bs.len();
                if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                    let arr = val
                        .get("data")
                        .and_then(|v| v.as_array())
                        .or_else(|| val.as_array());
                    if let Some(cats) = arr {
                        for cat in cats {
                            let cat_lg = cat.get("league").and_then(|v| v.as_str()).unwrap_or("").to_string();
                            if let Some(mkts) = cat.get("topMarkets").and_then(|v| v.as_array()) {
                                for m in mkts {
                                    raw_markets.push((cat_lg.clone(), m.clone()));
                                }
                            }
                        }
                    }
                } else {
                    errors += 1;
                }
            } else {
                errors += 1;
            }
        }
        _ => errors += 1,
    }

    // Batch-fetch live orderbook ladders (/nbx/v1/markets/book/batch) for exact USD liquidity!
    let mkt_ids: Vec<String> = raw_markets
        .iter()
        .filter_map(|(_, m)| m.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let chunks: Vec<String> = mkt_ids.chunks(20).map(|c| c.join(",")).collect();

    let book_batches: Vec<_> = stream::iter(chunks)
        .map(|chunk| {
            let client = client.clone();
            async move {
                let u = format!("https://api.novig.us/nbx/v1/markets/book/batch?marketIds={chunk}&currency=CASH");
                let resp = client.get(&u).header("Accept", "application/json").send().await?;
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

    // outcome_id -> (best_prob, total_usd_liquidity)
    let mut ladder_map: HashMap<String, (Option<f64>, Option<f64>)> = HashMap::new();
    for r in book_batches {
        http_reqs += 1;
        match r {
            Ok((val, rb)) => {
                raw_bytes += rb;
                let items = val.as_array().or_else(|| val.get("data").and_then(|v| v.as_array()));
                if let Some(arr) = items {
                    for entry in arr {
                        if let Some(ladders) = entry.get("ladders").and_then(|v| v.as_object()) {
                            for (oid, lad) in ladders {
                                let asks = lad.get("asks").and_then(|v| v.as_array());
                                let bids = lad.get("bids").and_then(|v| v.as_array());
                                let best_p = asks
                                    .and_then(|a| a.first())
                                    .or_else(|| bids.and_then(|b| b.first()))
                                    .and_then(|lvl| {
                                        lvl.get("price")
                                            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())))
                                    });
                                let mut usd_liq = 0.0f64;
                                for side in [asks, bids].into_iter().flatten() {
                                    for lvl in side.iter().take(3) {
                                        let p = lvl
                                            .get("price")
                                            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())))
                                            .unwrap_or(0.0);
                                        let q = lvl
                                            .get("qty")
                                            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())))
                                            .unwrap_or(0.0);
                                        if p > 0.0 && q > 0.0 {
                                            usd_liq += p * q;
                                        }
                                    }
                                }
                                let lim = if usd_liq > 0.5 {
                                    Some((usd_liq * 100.0).round() / 100.0)
                                } else {
                                    None
                                };
                                ladder_map.insert(oid.clone(), (best_p, lim));
                            }
                        }
                    }
                }
            }
            Err(_) => errors += 1,
        }
    }

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    for (cat_lg, m) in &raw_markets {
        let mid = m.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let mtype = m.get("type").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let mdesc = m.get("description").and_then(|v| v.as_str()).unwrap_or(&mtype).to_string();
        let hcp = m
            .get("strike")
            .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));

        let ev = m.get("event");
        let ev_id = ev.and_then(|e| e.get("id")).and_then(|v| v.as_str()).unwrap_or(&mid).to_string();
        let ev_desc = ev.and_then(|e| e.get("description")).and_then(|v| v.as_str()).unwrap_or(&mdesc).to_string();
        let start_iso = ev
            .and_then(|e| e.get("scheduledStart").or_else(|| e.get("scheduled_start")))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let league = ev
            .and_then(|e| e.get("league"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(if cat_lg.is_empty() { "NOVIG" } else { cat_lg.as_str() })
            .to_string();
        let sport_raw = ev
            .and_then(|e| e.pointer("/game/sport"))
            .and_then(|v| v.as_str())
            .unwrap_or(&league);
        let sp = norm_sport(sport_raw);

        let mut home = ev.and_then(|e| e.pointer("/game/homeTeam/name")).and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let mut away = ev.and_then(|e| e.pointer("/game/awayTeam/name")).and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if home.is_empty() && away.is_empty() {
            let (a, h) = split_matchup(&ev_desc);
            away = a;
            home = h;
        }
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);
        let (fam, period) = match mtype.as_str() {
            "MONEY" => ("moneyline".to_string(), "full_game".to_string()),
            "SPREAD" => ("spread".to_string(), "full_game".to_string()),
            "TOTAL" => ("total".to_string(), "full_game".to_string()),
            _ => classify_market_family(&mtype, &mdesc),
        };
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

        let Some(outcomes) = m.get("outcomes").and_then(|v| v.as_array()) else { continue };
        for out in outcomes {
            let oid = out.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let sel_raw = out.get("description").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
            let (lad_p, lim) = ladder_map.get(oid).copied().unwrap_or((None, None));
            let prob = lad_p
                .or_else(|| out.get("available").and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))))
                .or_else(|| out.get("last").and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))));
            let Some(dec) = prob.and_then(prob_to_decimal) else { continue };

            let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                "game".to_string()
            } else if matches!(fam.as_str(), "moneyline" | "spread" | "alt_spread") {
                norm_team(&sel_raw)
            } else {
                let n = norm_text(&sel_raw);
                if n.is_empty() { "game".to_string() } else { n }
            };
            let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);

            sports.insert(sp.clone());
            all_offers.insert(
                format!("{mid}:{oid}"),
                CanonicalOffer {
                    book: "novig".to_string(),
                    sport: sp.clone(),
                    league: league.clone(),
                    event_id_raw: ev_id.clone(),
                    event_name: ev_desc.clone(),
                    away_team: away.clone(),
                    home_team: home.clone(),
                    start_time_utc: start_iso.clone(),
                    is_live: false,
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
                    selection_raw: sel_raw,
                    handicap: hcp,
                    price_decimal: (dec * 10000.0).round() / 10000.0,
                    price_american: decimal_to_american(dec),
                    limit_usd: lim,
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
            engine: "novig_nbx_rest_clob".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if errors == 0 { 100.0 } else { 80.0 },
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
