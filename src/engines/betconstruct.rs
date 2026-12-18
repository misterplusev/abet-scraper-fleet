//! Shared-Oddsmaker Async HTTP/2 Rust Engine: BETCONSTRUCT SWARM (`betconstruct_swarm_lp_v1`).
//!
//! Verified in OC-W12-4 across 5 live prematch brands (`gbets`, `vbet`, `highbet_mga`,
//! `highbet_uk`, `vbet_fr`; `ijuego` is live-only with 0 prematch and kept disabled):
//!   1. `POST https://eu-swarm-lp.betconstruct.com/` `request_session` -> `$.data.sid`
//!      (held strictly in-process memory ONLY; NEVER logged, printed, or persisted).
//!   2. `POST https://eu-swarm-lp.betconstruct.com/` with header `swarm-session: <sid>`
//!      and sport-scoped `where.game = {"sport_alias": alias, "is_live": 0}`.
//!   3. Non-fatal handling of HTTP 200 JSON `{"code": 22, "msg": "Limit reached"}`.

use std::collections::HashSet;
use std::time::Instant;

use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde_json::{json, Value};

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, CanonicalOffer,
};

const BETCONSTRUCT_SWARM_URL: &str = "https://eu-swarm-lp.betconstruct.com/";

#[derive(Debug, Clone)]
pub struct BetConstructSite {
    pub book_name: &'static str,
    pub site_id: u64,
    pub origin: &'static str,
    pub referer: &'static str,
}

pub const BETCONSTRUCT_VERIFIED_SITES: &[BetConstructSite] = &[
    BetConstructSite {
        book_name: "gbets",
        site_id: 18748431,
        origin: "https://www.gbets.co.za",
        referer: "https://www.gbets.co.za/",
    },
    BetConstructSite {
        book_name: "vbet",
        site_id: 0,
        origin: "https://www.vbet.com",
        referer: "https://www.vbet.com/",
    },
    BetConstructSite {
        book_name: "highbet_mga",
        site_id: 18766698,
        origin: "https://www.highbet.com",
        referer: "https://www.highbet.com/",
    },
    BetConstructSite {
        book_name: "highbet_uk",
        site_id: 18764172,
        origin: "https://www.highbet.co.uk",
        referer: "https://www.highbet.co.uk/",
    },
    BetConstructSite {
        book_name: "vbet_fr",
        site_id: 18746848,
        origin: "https://www.vbet.fr",
        referer: "https://www.vbet.fr/",
    },
    // Disabled: OC-W12-4 verified `ijuego` (site_id=352, origin="https://sportsbook.ijuego.es",
    // referer="https://www.casinogranvia.es/apuestas-deportivas.html") as LIVE_ONLY (0 prematch).
];

const SWARM_PREMATCH_SPORTS: &[&str] = &["Basketball", "Tennis"];

/// Parses nested BetConstruct Swarm `$.data.data.game.{gid}.market.{mid}.event.{eid}` JSON.
/// Returns `Err(22)` cleanly when Swarm answers HTTP 200 `{"code": 22, "msg": "Limit reached"}`.
pub fn parse_betconstruct_swarm(
    book: &str,
    val: &Value,
    default_sport: &str,
    observed_ms: i64,
) -> Result<Vec<CanonicalOffer>, i64> {
    if let Some(code) = val.get("code").and_then(|v| v.as_i64()) {
        if code != 0 {
            return Err(code);
        }
    }

    let Some(games) = val
        .pointer("/data/data/game")
        .or_else(|| val.pointer("/data/game"))
        .and_then(|v| v.as_object())
    else {
        return Ok(Vec::new());
    };

    let mut offers = Vec::new();
    for (gid_key, game) in games {
        if game.get("is_blocked").and_then(|v| v.as_i64()).unwrap_or(0) != 0 {
            continue;
        }
        let ev_id = {
            let id_s = json_id_str(game.get("id"));
            if id_s.is_empty() { gid_key.trim().to_string() } else { id_s }
        };
        if ev_id.is_empty() {
            continue;
        }

        let home = game.get("team1_name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let away = game.get("team2_name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if home.is_empty() && away.is_empty() {
            continue;
        }
        let ev_name = if !away.is_empty() && !home.is_empty() {
            format!("{away} @ {home}")
        } else {
            format!("{home}{away}")
        };
        let is_live = game.get("is_live").and_then(|v| v.as_i64()).unwrap_or(0) != 0;
        let start_iso = game
            .get("start_ts")
            .and_then(|v| v.as_i64())
            .and_then(|ts| Utc.timestamp_opt(ts, 0).single())
            .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_default();

        let sport_alias = game
            .get("sport_alias")
            .and_then(|v| v.as_str())
            .unwrap_or(default_sport);
        let sp = norm_sport(sport_alias);
        let region = game
            .get("region_alias")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let league = if !region.is_empty() {
            format!("{} {}", sport_alias, region)
        } else {
            sport_alias.to_uppercase()
        };
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let Some(markets) = game.get("market").and_then(|v| v.as_object()) else {
            continue;
        };
        for (mid_key, mkt) in markets {
            let mid = {
                let s = json_id_str(mkt.get("id"));
                if s.is_empty() { mid_key.trim().to_string() } else { s }
            };
            if mid.is_empty() {
                continue;
            }
            let raw_mtype = mkt
                .get("market_type")
                .or_else(|| mkt.get("type"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let raw_mname = mkt
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or(&raw_mtype)
                .to_string();
            let (fam, period) = classify_market_family(&raw_mtype, &raw_mname);
            let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
            let rule = if fam == "moneyline_3way" {
                "3way_reg"
            } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                "reg_90m"
            } else {
                "incl_ot"
            };

            let Some(events_map) = mkt.get("event").and_then(|v| v.as_object()) else {
                continue;
            };
            for (eid_key, sel_obj) in events_map {
                let sel_id = {
                    let s = json_id_str(sel_obj.get("id"));
                    if s.is_empty() { eid_key.trim().to_string() } else { s }
                };
                if sel_id.is_empty() {
                    continue;
                }
                let Some(price) = sel_obj.get("price").and_then(|v| v.as_f64()) else {
                    continue;
                };
                if !price.is_finite() || price <= 1.0001 {
                    continue;
                }
                let raw_sel_name = sel_obj
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .or_else(|| sel_obj.get("type_1").and_then(|v| v.as_str()).map(|s| s.trim()))
                    .unwrap_or("");
                if raw_sel_name.is_empty() {
                    continue;
                }
                let hcp = sel_obj.get("base").and_then(|v| v.as_f64()).filter(|x| x.is_finite());

                let sel_display = match raw_sel_name {
                    "W1" | "1" | "Home" if !home.is_empty() => home.clone(),
                    "W2" | "2" | "Away" if !away.is_empty() => away.clone(),
                    _ => raw_sel_name.to_string(),
                };
                let (pred, eq_mode) = if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                    let team_n = norm_team(&sel_display);
                    if let Some(h) = hcp {
                        (format!("TEAM:{team_n}:HCP:{h:+.2}"), "exact".to_string())
                    } else {
                        (format!("WIN:{team_n}"), "exact".to_string())
                    }
                } else {
                    parse_discrete_predicate(stat_name, &sel_display, hcp)
                };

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
                    raw_market_type: raw_mtype.clone(),
                    raw_market_name: raw_mname.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject: if fam.starts_with("prop_") { norm_text(&sel_display) } else { "game".to_string() },
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: rule.to_string(),
                    selection_raw: sel_display,
                    selection_id_raw: sel_id,
                    handicap: hcp,
                    price_decimal: price,
                    price_american: decimal_to_american(price),
                    limit_usd: None,
                    observed_at_ms: observed_ms,
                });
            }
        }
    }
    Ok(offers)
}

pub async fn scrape_betconstruct_site(client: &Client, site: &BetConstructSite) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut http_requests = 0usize;
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    let mut all_offers: Vec<CanonicalOffer> = Vec::new();

    // Step 1: In-memory session handshake (sid NEVER logged or persisted)
    let session_body = json!({
        "command": "request_session",
        "params": {
            "language": "eng",
            "site_id": site.site_id,
            "source": 42,
            "release_date": "12/17/2026-00:00"
        },
        "rid": "1"
    });
    http_requests += 1;
    let sid_opt: Option<String> = match client
        .post(BETCONSTRUCT_SWARM_URL)
        .header("Content-Type", "application/json")
        .header("Origin", site.origin)
        .header("Referer", site.referer)
        .json(&session_body)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(b) => {
                raw_bytes += b.len();
                serde_json::from_slice::<Value>(&b)
                    .ok()
                    .and_then(|v| v.pointer("/data/sid").and_then(|s| s.as_str()).map(|s| s.to_string()))
                    .filter(|s| !s.is_empty())
            }
            Err(_) => {
                errors += 1;
                None
            }
        },
        _ => {
            errors += 1;
            None
        }
    };

    // Step 2: Sport-scoped prematch queries using in-memory `swarm-session` header
    if let Some(sid) = sid_opt {
        for (idx, sport_alias) in SWARM_PREMATCH_SPORTS.iter().enumerate() {
            let get_body = json!({
                "command": "get",
                "params": {
                    "source": "betting",
                    "what": {
                        "game": ["id", "sport_alias", "region_alias", "team1_name", "team2_name", "is_live", "start_ts", "is_blocked", "markets_count", "_parent_id"],
                        "market": ["id", "type", "name", "group_name", "market_type", "order"],
                        "event": ["id", "price", "type_1", "name", "base", "order"]
                    },
                    "where": {
                        "game": {
                            "sport_alias": sport_alias,
                            "is_live": 0
                        }
                    }
                },
                "rid": (idx + 2).to_string()
            });
            http_requests += 1;
            match client
                .post(BETCONSTRUCT_SWARM_URL)
                .header("Content-Type", "application/json")
                .header("Origin", site.origin)
                .header("Referer", site.referer)
                .header("swarm-session", sid.as_str())
                .json(&get_body)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                    Ok(b) => {
                        raw_bytes += b.len();
                        match serde_json::from_slice::<Value>(&b) {
                            Ok(val) => match parse_betconstruct_swarm(site.book_name, &val, sport_alias, observed_ms) {
                                Ok(mut offs) => all_offers.append(&mut offs),
                                // HTTP 200 JSON code=22 ("Limit reached") is handled non-fatally
                                Err(22) => {}
                                Err(_) => errors += 1,
                            },
                            Err(_) => errors += 1,
                        }
                    }
                    Err(_) => errors += 1,
                },
                Ok(resp) => {
                    errors += 1;
                    crate::engines::note_error(site.book_name, &format!("{sport_alias}: HTTP {}", resp.status().as_u16()));
                }
                Err(e) => {
                    errors += 1;
                    crate::engines::note_fetch_error(site.book_name, &e);
                }
            }
        }
    }

    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
    let events_set: HashSet<&str> = all_offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let sports_set: HashSet<&str> = all_offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues_set: HashSet<&str> = all_offers.iter().map(|o| o.league.as_str()).collect();
    let families_set: HashSet<&str> = all_offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let prop_offers = all_offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count();
    let discrete_equiv_offers = all_offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count();

    BookCycleResult {
        telemetry: BookTelemetry {
            book: site.book_name.to_string(),
            engine: "betconstruct".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports_set.len(),
            leagues_count: leagues_set.len(),
            upstream_total_events: Some(events_set.len()),
            captured_events: events_set.len(),
            completeness_pct: if events_set.is_empty() { 0.0 } else { 100.0 },
            total_offers: all_offers.len(),
            prop_offers,
            discrete_equiv_offers,
            offers_with_limit_usd: 0,
            market_families_count: families_set.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers: all_offers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_betconstruct_nested_parsing_and_code22_nonfatal() {
        let sample = json!({
            "code": 0,
            "data": {
                "data": {
                    "game": {
                        "9001": {
                            "id": 9001,
                            "sport_alias": "Basketball",
                            "region_alias": "USA",
                            "team1_name": "Los Angeles Lakers",
                            "team2_name": "Boston Celtics",
                            "is_live": 0,
                            "is_blocked": 0,
                            "start_ts": 1797552000,
                            "market": {
                                "5001": {
                                    "id": 5001,
                                    "type": "Total",
                                    "market_type": "MatchTotal",
                                    "name": "Total Points",
                                    "event": {
                                        "7001": { "id": 7001, "name": "Over", "type_1": "Over", "base": 224.5, "price": 1.91 },
                                        "7002": { "id": 7002, "name": "Under", "type_1": "Under", "base": 224.5, "price": 1.95 }
                                    }
                                }
                            }
                        },
                        "9002": {
                            "id": 9002,
                            "sport_alias": "Basketball",
                            "team1_name": "Blocked A",
                            "team2_name": "Blocked B",
                            "is_blocked": 1,
                            "market": {}
                        }
                    }
                }
            }
        });
        let parsed = parse_betconstruct_swarm("gbets", &sample, "Basketball", 1797500000000).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].book, "gbets");
        assert_eq!(parsed[0].event_id_raw, "9001");
        assert_eq!(parsed[0].market_id_raw, "5001");
        assert!(parsed.iter().any(|o| o.selection_id_raw == "7001" && (o.price_decimal - 1.91).abs() < 1e-9 && o.handicap == Some(224.5)));
        assert!(parsed.iter().any(|o| o.selection_id_raw == "7002" && (o.price_decimal - 1.95).abs() < 1e-9));

        // HTTP 200 JSON code:22 Limit reached must be returned cleanly without panic
        let limit_reached = json!({"code": 22, "msg": "Limit reached"});
        assert_eq!(parse_betconstruct_swarm("gbets", &limit_reached, "Soccer", 1797500000000).unwrap_err(), 22);
    }
}
