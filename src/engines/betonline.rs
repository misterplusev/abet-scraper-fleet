//! Book Engine #6 (Pure Rust Async HTTP/2): BetOnline (Sharp Offshore via Verified CF Relay + Native Limits!).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, json_id_str, norm_sport, norm_team,
    parse_discrete_predicate, CanonicalOffer,
};

const BOL_BASE: &str = "https://abet-betonline-cloudflare-proof.abetco.workers.dev/scrape";
const LOWVIG_BY_LEAGUE_URL: &str = "https://api-offering.lowvig.ag/api/offering/Sports/offering-by-league";
const BOL_SPORTS: &[(&str, &str)] = &[
    ("football", "football"),
    ("basketball", "basketball"),
    ("hockey", "hockey"),
    ("baseball", "baseball"),
    ("football_cfb", "football"),
    ("basketball_cbb", "basketball"),
];
const LOWVIG_LEAGUES: &[(&str, &str, &str, &str)] = &[
    ("football", "nfl", "football", "NFL"),
    ("football", "ncaa", "football", "CFB"),
    ("basketball", "nba", "basketball", "NBA"),
    ("basketball", "ncaa", "basketball", "NCAAB"),
    ("hockey", "nhl", "hockey", "NHL"),
    ("baseball", "mlb", "baseball", "MLB"),
];

fn american_to_dec(amer: f64) -> Option<f64> {
    if !amer.is_finite() || amer.abs() < 100.0 {
        return None;
    }
    if amer > 0.0 {
        Some(1.0 + amer / 100.0)
    } else {
        Some(1.0 + 100.0 / amer.abs())
    }
}

fn line_dec(obj: &Value) -> Option<(f64, Option<i32>)> {
    let dec = obj.get("DecimalLine").and_then(|v| v.as_f64()).filter(|&d| d > 1.0001);
    let amer = obj.get("Line").and_then(|v| v.as_f64());
    if let Some(d) = dec {
        return Some((d, amer.map(|a| a.round() as i32).or_else(|| decimal_to_american(d))));
    }
    if let Some(a) = amer {
        if let Some(d) = american_to_dec(a) {
            return Some((d, Some(a.round() as i32)));
        }
    }
    None
}

fn positive_limit(v: Option<&Value>) -> Option<f64> {
    v.and_then(|x| x.as_f64()).filter(|&n| n > 0.0)
}

pub fn parse_game_offering(book: &str, go: &Value, default_sport: &str, default_league: Option<&str>, observed_ms: i64) -> Vec<CanonicalOffer> {
    let raw_lg = go.get("League").and_then(|v| v.as_str()).unwrap_or("");
    let league = if let Some(dl) = default_league {
        dl.to_string()
    } else if !raw_lg.is_empty() {
        raw_lg.to_uppercase()
    } else {
        default_sport.to_uppercase()
    };
    let Some(games) = go.get("GamesDescription").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let sp = norm_sport(default_sport);
    let mut offers = Vec::new();
    let sep = if book == "lowvig" { "_" } else { ":" };

    for entry in games {
        let Some(g) = entry.get("Game") else { continue };
        let gid = json_id_str(g.get("GameId"));
        let away = g.get("AwayTeam").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let home = g.get("HomeTeam").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if away.is_empty() || home.is_empty() {
            continue;
        }
        let ev_name = format!("{away} @ {home}");
        let start_iso = g.get("WagerCutOff").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let lim = g.get("Limit");
        let lim_ml = lim.and_then(|l| positive_limit(l.get("MoneyLine")).or_else(|| positive_limit(l.get("Global"))));
        let lim_sp = lim.and_then(|l| positive_limit(l.get("Spread")).or_else(|| positive_limit(l.get("Global"))));
        let lim_tot = lim.and_then(|l| positive_limit(l.get("Total")).or_else(|| positive_limit(l.get("Global"))));

        for (side_key, team) in [("AwayLine", &away), ("HomeLine", &home)] {
            let Some(sl) = g.get(side_key) else { continue };

            // Moneyline
            if let Some(ml) = sl.get("MoneyLine") {
                if let Some((dec, amer)) = line_dec(ml) {
                    let (pred, eq) = parse_discrete_predicate("moneyline", team, None);
                    offers.push(CanonicalOffer {
                        book: book.to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: gid.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live: false,
                        market_id_raw: if gid.is_empty() { String::new() } else { format!("{gid}{sep}ml") },
                        raw_market_type: "MoneyLine".to_string(),
                        raw_market_name: "Moneyline".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "moneyline".to_string(),
                        period: "full_game".to_string(),
                        subject: norm_team(team),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_id_raw: if gid.is_empty() { String::new() } else { format!("{gid}{sep}ml{sep}{side_key}") },
                        selection_raw: team.clone(),
                        handicap: None,
                        price_decimal: (dec * 10000.0).round() / 10000.0,
                        price_american: amer,
                        limit_usd: lim_ml,
                        observed_at_ms: observed_ms,
                    });
                }
            }

            // Spread
            if let Some(sp_obj) = sl.get("SpreadLine") {
                if let (Some(pt), Some((dec, amer))) = (sp_obj.get("Point").and_then(|v| v.as_f64()), line_dec(sp_obj)) {
                    let (pred, eq) = parse_discrete_predicate("spread", team, Some(pt));
                    let pt_slug = format!("{:.1}", pt).replace('+', "p").replace('-', "m");
                    offers.push(CanonicalOffer {
                        book: book.to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: gid.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live: false,
                        market_id_raw: if gid.is_empty() { String::new() } else { format!("{gid}{sep}spread") },
                        raw_market_type: "SpreadLine".to_string(),
                        raw_market_name: "Spread".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "spread".to_string(),
                        period: "full_game".to_string(),
                        subject: norm_team(team),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_id_raw: if gid.is_empty() {
                            String::new()
                        } else if book == "lowvig" {
                            format!("{gid}_spread_{side_key}_{pt_slug}")
                        } else {
                            format!("{gid}:spread:{side_key}:{pt:+.1}")
                        },
                        selection_raw: format!("{team} {pt:+}"),
                        handicap: Some(pt),
                        price_decimal: (dec * 10000.0).round() / 10000.0,
                        price_american: amer,
                        limit_usd: lim_sp,
                        observed_at_ms: observed_ms,
                    });
                }
            }

            // Total (AwayLine holds Over, HomeLine holds Under in BetOnline/LowVig schema)
            if let Some(tot_obj) = sl.get("TotalLine") {
                if let (Some(pt), Some((dec, amer))) = (tot_obj.get("Point").and_then(|v| v.as_f64()), line_dec(tot_obj)) {
                    let side_lbl = if side_key == "AwayLine" { "Over" } else { "Under" };
                    let (pred, eq) = parse_discrete_predicate("total", side_lbl, Some(pt.abs()));
                    offers.push(CanonicalOffer {
                        book: book.to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: gid.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live: false,
                        market_id_raw: if gid.is_empty() { String::new() } else { format!("{gid}{sep}total") },
                        raw_market_type: "TotalLine".to_string(),
                        raw_market_name: "Total".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "total".to_string(),
                        period: "full_game".to_string(),
                        subject: "game".to_string(),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_id_raw: if gid.is_empty() {
                            String::new()
                        } else {
                            format!("{gid}{sep}total{sep}{side_lbl}{sep}{:.1}", pt.abs())
                        },
                        selection_raw: format!("{side_lbl} {}", pt.abs()),
                        handicap: Some(pt.abs()),
                        price_decimal: (dec * 10000.0).round() / 10000.0,
                        price_american: amer,
                        limit_usd: lim_tot,
                        observed_at_ms: observed_ms,
                    });
                }
            }
        }
    }
    offers
}

fn parse_betonline(val: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(go) = val.pointer("/raw_json/GameOffering").or_else(|| val.get("GameOffering")) else {
        return Vec::new();
    };
    parse_game_offering("betonline", go, default_sport, None, observed_ms)
}

pub async fn scrape_betonline(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String)> = BOL_SPORTS
        .iter()
        .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(route_sp, canon_sp)| {
            let client = client.clone();
            async move {
                let url = format!("{BOL_BASE}/{route_sp}?include_raw=1&raw_mode=full");
                let resp = client.get(&url).send().await?;
                let bs = resp.bytes().await?;
                let len = bs.len();
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_betonline(&val, &canon_sp, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((canon_sp, offs, len))
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut active_sports: HashSet<String> = HashSet::new();

    for r in results {
        match r {
            Ok((sp, offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}", o.market_id_raw, o.selection_raw), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "betonline".to_string(),
            engine: "betonline_cf_relay".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: 100.0,
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}

/// Direct LowVig scraper (`gsetting: lvnasite`, identical GameOffering schema to BetOnline).
/// Certified GREEN_2LEG_ARB sharp book in OC-W7-1; verified HTTP 200 direct public POST.
pub async fn scrape_lowvig(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String, String, String)> = LOWVIG_LEAGUES
        .iter()
        .map(|(a, b, c, d)| ((*a).to_string(), (*b).to_string(), (*c).to_string(), (*d).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(api_sp, api_lg, canon_sp, canon_lg)| {
            let client = client.clone();
            async move {
                let body = serde_json::json!({
                    "Sport": api_sp,
                    "League": api_lg,
                    "ScheduleText": serde_json::Value::Null,
                    "filterTime": 0
                });
                let resp = client
                    .post(LOWVIG_BY_LEAGUE_URL)
                    .header("Accept", "application/json")
                    .header("Content-Type", "application/json")
                    .header("gsetting", "lvnasite")
                    .header("Origin", "https://www.lowvig.ag")
                    .header("Referer", "https://www.lowvig.ag/")
                    .header("utc-offset", "0")
                    .json(&body)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(format!("HTTP {}", resp.status()).into());
                }
                let bs = resp.bytes().await?;
                let len = bs.len();
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = val
                    .get("GameOffering")
                    .map(|go| parse_game_offering("lowvig", go, &canon_sp, Some(&canon_lg), observed_ms))
                    .unwrap_or_default();
                Ok((canon_sp, offs, len))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut active_sports: HashSet<String> = HashSet::new();

    for r in results {
        match r {
            Ok((sp, offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}", o.market_id_raw, o.selection_id_raw), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "lowvig".to_string(),
            engine: "betonline".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: 100.0,
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: limits_cnt,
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
    use serde_json::json;

    #[test]
    fn test_lowvig_game_offering_parser_clean_ids() {
        let sample = json!({
            "League": "NFL",
            "GamesDescription": [{
                "Game": {
                    "GameId": 551234,
                    "AwayTeam": "San Francisco 49ers",
                    "HomeTeam": "Los Angeles Chargers",
                    "WagerCutOff": "2026-12-18T01:15:00Z",
                    "Limit": { "MoneyLine": 5000.0, "Spread": 10000.0, "Total": 5000.0 },
                    "AwayLine": {
                        "MoneyLine": { "Line": -590.0 },
                        "SpreadLine": { "Point": -10.5, "Line": -108.0 },
                        "TotalLine": { "Point": 50.5, "Line": -110.0 }
                    },
                    "HomeLine": {
                        "MoneyLine": { "Line": 440.0 },
                        "SpreadLine": { "Point": 10.5, "Line": -112.0 },
                        "TotalLine": { "Point": 50.5, "Line": -110.0 }
                    }
                }
            }]
        });
        let offs = parse_game_offering("lowvig", &sample, "football", Some("NFL"), 1797500000000);
        assert_eq!(offs.len(), 6);
        assert!(offs.iter().all(|o| o.book == "lowvig" && !o.market_id_raw.contains(':') && !o.selection_id_raw.contains(':')));
    }
}
