//! High-Speed Async HTTP/2 Rust Engine: BOVADA (Full Sports + Alt Lines + Player Props).
//!
//! Uses Bovada's public unauthenticated JSON feed:
//!   `https://www.bovada.lv/services/sports/event/v2/events/A/description/{sport}/{league}`
//! Captures every displayGroup, market, and outcome (game lines, alternates, player props).
//! Bovada does not expose per-market limits, so `limit_usd` stays `None` honestly.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::{TimeZone, Utc};
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const BOVADA_LEAGUES: &[(&str, &str, &str)] = &[
    ("football", "nfl", "NFL"),
    ("football", "college-football", "NCAAF"),
    ("basketball", "nba", "NBA"),
    ("basketball", "college-basketball", "NCAAB"),
    ("hockey", "nhl", "NHL"),
    ("baseball", "mlb", "MLB"),
    ("soccer", "england-premier-league", "EPL"),
    ("soccer", "uefa-champions-league", "UCL"),
    ("soccer", "spain-la-liga", "La Liga"),
    ("ufc-mma", "ufc", "UFC"),
    ("tennis", "atp", "ATP"),
    ("tennis", "wta", "WTA"),
];

fn parse_american_str(s: &str) -> Option<i32> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    if t.eq_ignore_ascii_case("EVEN") {
        return Some(100);
    }
    t.replace('+', "").parse::<i32>().ok()
}

fn american_to_decimal(am: i32) -> f64 {
    if am >= 100 {
        1.0 + (am as f64) / 100.0
    } else if am <= -100 {
        1.0 + 100.0 / (am.unsigned_abs() as f64)
    } else {
        0.0
    }
}

fn epoch_ms_to_iso(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

fn parse_bovada_payload(
    val: &Value,
    sport_slug: &str,
    default_league: &str,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    let Some(buckets) = val.as_array() else {
        return Vec::new();
    };
    let sp = norm_sport(sport_slug);
    let mut offers = Vec::new();

    for bucket in buckets {
        let league_name = bucket
            .get("path")
            .and_then(|v| v.as_array())
            .and_then(|arr| arr.first())
            .and_then(|p| p.get("description"))
            .and_then(|v| v.as_str())
            .unwrap_or(default_league)
            .to_string();

        let Some(events) = bucket.get("events").and_then(|v| v.as_array()) else {
            continue;
        };

        for ev in events {
            let ev_id = ev.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
            let ev_desc = ev.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let is_live = ev.get("live").and_then(|v| v.as_bool()).unwrap_or(false);
            let start_iso = ev
                .get("startTime")
                .and_then(|v| v.as_i64())
                .map(epoch_ms_to_iso)
                .unwrap_or_default();

            let mut home = String::new();
            let mut away = String::new();
            if let Some(comps) = ev.get("competitors").and_then(|v| v.as_array()) {
                for c in comps {
                    let cname = c.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    if c.get("home").and_then(|v| v.as_bool()).unwrap_or(false) {
                        home = cname;
                    } else if away.is_empty() {
                        away = cname;
                    }
                }
            }
            if home.is_empty() && away.is_empty() {
                let (a, h) = split_matchup(&ev_desc);
                away = a;
                home = h;
            }
            let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

            let Some(dgroups) = ev.get("displayGroups").and_then(|v| v.as_array()) else {
                continue;
            };
            for dg in dgroups {
                let dg_name = dg.get("description").and_then(|v| v.as_str()).unwrap_or("");
                let Some(markets) = dg.get("markets").and_then(|v| v.as_array()) else {
                    continue;
                };
                for mkt in markets {
                    let status = mkt.get("status").and_then(|v| v.as_str()).unwrap_or("O");
                    if status.eq_ignore_ascii_case("S") || status.eq_ignore_ascii_case("C") {
                        continue;
                    }
                    let mid = mkt.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
                    let raw_mname = mkt.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let raw_mkey = mkt.get("descriptionKey").and_then(|v| v.as_str()).unwrap_or(dg_name).to_string();
                    let combined_name = if raw_mname.is_empty() { raw_mkey.clone() } else { raw_mname.clone() };
                    let (fam, period) = classify_market_family(&raw_mkey, &combined_name);
                    let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

                    let rule = if fam == "moneyline_3way" {
                        "3way_reg"
                    } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                        "reg_90m"
                    } else {
                        "incl_ot"
                    }
                    .to_string();

                    let Some(outcomes) = mkt.get("outcomes").and_then(|v| v.as_array()) else {
                        continue;
                    };
                    for out in outcomes {
                        let ostatus = out.get("status").and_then(|v| v.as_str()).unwrap_or("O");
                        if ostatus.eq_ignore_ascii_case("S") || ostatus.eq_ignore_ascii_case("C") {
                            continue;
                        }
                        let Some(price) = out.get("price") else { continue };
                        let mut dec = price
                            .get("decimal")
                            .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()))
                            .unwrap_or(0.0);
                        let am_opt = price
                            .get("american")
                            .and_then(|v| v.as_str().and_then(parse_american_str).or_else(|| v.as_i64().map(|x| x as i32)));
                        if dec <= 1.0001 {
                            if let Some(am) = am_opt {
                                dec = american_to_decimal(am);
                            }
                        }
                        if dec <= 1.0001 {
                            continue;
                        }

                        let mut hcp = price
                            .get("handicap")
                            .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()));
                        if hcp == Some(0.0) && matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "btts") {
                            hcp = None;
                        }

                        let sel_raw = out.get("description").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                        let otype = out.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        let pred_text = if otype == "O" || sel_raw.eq_ignore_ascii_case("Over") {
                            "Over".to_string()
                        } else if otype == "U" || sel_raw.eq_ignore_ascii_case("Under") {
                            "Under".to_string()
                        } else {
                            sel_raw.clone()
                        };

                        let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                            "game".to_string()
                        } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                            norm_team(&sel_raw)
                        } else {
                            let n = norm_text(&sel_raw);
                            if n.is_empty() { "game".to_string() } else { n }
                        };

                        let (pred, eq_mode) = parse_discrete_predicate(stat_name, &pred_text, hcp);

                        offers.push(CanonicalOffer {
                            book: "bovada".to_string(),
                            sport: sp.clone(),
                            league: league_name.clone(),
                            event_id_raw: ev_id.clone(),
                            event_name: ev_desc.clone(),
                            away_team: away.clone(),
                            home_team: home.clone(),
                            start_time_utc: start_iso.clone(),
                            is_live,
                            market_id_raw: mid.clone(),
                            raw_market_type: raw_mkey.clone(),
                            raw_market_name: combined_name.clone(),
                            canonical_event_key: ev_key.clone(),
                            canonical_market_family: fam.clone(),
                            period: period.clone(),
                            subject,
                            canonical_predicate: pred,
                            equiv_mode: eq_mode,
                            settlement_rule: rule.clone(),
                            selection_id_raw: out.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                            selection_raw: sel_raw,
                            handicap: hcp,
                            price_decimal: (dec * 10000.0).round() / 10000.0,
                            price_american: am_opt.or_else(|| decimal_to_american(dec)),
                            limit_usd: None,
                            observed_at_ms: observed_ms,
                        });
                    }
                }
            }
        }
    }
    offers
}

pub async fn scrape_bovada(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String, String)> = BOVADA_LEAGUES
        .iter()
        .map(|(s, l, d)| ((*s).to_string(), (*l).to_string(), (*d).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(sp, lg, dflt)| {
            let client = client.clone();
            async move {
                let url = format!("https://www.bovada.lv/services/sports/event/v2/events/A/description/{sp}/{lg}");
                let resp = client
                    .get(&url)
                    .header("Accept", "application/json")
                    .header("Accept-Language", "en-US,en;q=0.9")
                    .send()
                    .await?;
                if resp.status().as_u16() == 404 {
                    return Ok::<_, Box<dyn std::error::Error + Send + Sync>>((Vec::new(), 0usize));
                }
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_bovada_payload(&val, &sp, &dflt, observed_ms);
                Ok((offs, bs.len()))
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;

    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    for r in results {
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
            book: "bovada".to_string(),
            engine: "bovada_v2_events".to_string(),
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
