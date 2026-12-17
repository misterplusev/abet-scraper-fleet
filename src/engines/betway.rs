//! Book Engine (Pure Rust Async HTTP/2): Betway (`betway.com` Next.js React-Flight JSON).
//!
//! Fetches Betway's public sport-group pages, unescapes `self.__next_f.push([1,"..."])` chunks,
//! balance-scans `{"events":{...},"markets":{...},"outcomes":{...}}` objects, and extracts
//! native numeric event/market/outcome IDs + decimal odds directly (zero auth, zero WAF).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const BETWAY_PAGES: &[(&str, &str, &str)] = &[
    ("https://betway.com/g/en/sports/grp/american-football/usa/nfl", "football", "NFL"),
    ("https://betway.com/g/en/sports/grp/basketball/usa/nba", "basketball", "NBA"),
    ("https://betway.com/g/en/sports/grp/ice-hockey/north-america/nhl", "hockey", "NHL"),
    ("https://betway.com/g/en/sports/grp/baseball/usa/mlb", "baseball", "MLB"),
    ("https://betway.com/g/en/sports/grp/basketball/usa/ncaab", "basketball", "NCAAB"),
    ("https://betway.com/g/en/sports/grp/american-football/usa/ncaaf", "football", "CFB"),
];

fn extract_flight_blob(html: &str) -> String {
    let mut blob = String::new();
    let needle = "self.__next_f.push([1,\"";
    let mut pos = 0usize;
    while let Some(rel) = html[pos..].find(needle) {
        let start = pos + rel + needle.len();
        let Some(end_rel) = html[start..].find("\"])</script>") else {
            break;
        };
        let raw = &html[start..start + end_rel];
        pos = start + end_rel + 12;
        let quoted = format!("\"{raw}\"");
        if let Ok(Value::String(unescaped)) = serde_json::from_str::<Value>(&quoted) {
            blob.push_str(&unescaped);
        }
    }
    blob
}

fn extract_event_objects(blob: &str) -> Vec<Value> {
    let mut objects = Vec::new();
    let bytes = blob.as_bytes();
    let needle = "{\"events\":{";
    let mut pos = 0usize;
    while let Some(rel) = blob[pos..].find(needle) {
        let start = pos + rel;
        let mut depth = 0i32;
        let mut in_str = false;
        let mut esc = false;
        let mut end_idx = None;
        for (offset, &b) in bytes[start..].iter().enumerate() {
            if in_str {
                if esc {
                    esc = false;
                } else if b == b'\\' {
                    esc = true;
                } else if b == b'"' {
                    in_str = false;
                }
                continue;
            }
            match b {
                b'"' => in_str = true,
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end_idx = Some(start + offset + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(end) = end_idx else {
            break;
        };
        if let Ok(val) = serde_json::from_str::<Value>(&blob[start..end]) {
            if val.get("events").and_then(|v| v.as_object()).is_some() {
                objects.push(val);
            }
        }
        pos = end;
    }
    objects
}

pub fn parse_betway_objects(
    objects: &[Value],
    default_sport: &str,
    default_league: &str,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    let mut events_map: HashMap<String, &Value> = HashMap::new();
    let mut markets_map: HashMap<String, &Value> = HashMap::new();
    let mut outcomes_map: HashMap<String, &Value> = HashMap::new();

    for obj in objects {
        if let Some(m) = obj.get("events").and_then(|v| v.as_object()) {
            for (k, v) in m {
                events_map.insert(k.clone(), v);
            }
        }
        if let Some(m) = obj.get("markets").and_then(|v| v.as_object()) {
            for (k, v) in m {
                markets_map.insert(k.clone(), v);
            }
        }
        if let Some(m) = obj.get("outcomes").and_then(|v| v.as_object()) {
            for (k, v) in m {
                outcomes_map.insert(k.clone(), v);
            }
        }
    }

    // Resolve home & away team per event from outcomes' `teamCName` (`--home-team-` / `--away-team-`)
    let mut home_by_ev: HashMap<String, String> = HashMap::new();
    let mut away_by_ev: HashMap<String, String> = HashMap::new();
    for oc in outcomes_map.values() {
        let eid = json_id_str(oc.get("eventId"));
        if eid.is_empty() {
            continue;
        }
        let tc = oc.get("teamCName").and_then(|v| v.as_str()).unwrap_or("");
        let nm = oc
            .pointer("/name/default")
            .or_else(|| oc.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if nm.is_empty() {
            continue;
        }
        if tc == "--home-team-" {
            home_by_ev.entry(eid).or_insert_with(|| nm.to_string());
        } else if tc == "--away-team-" {
            away_by_ev.entry(eid).or_insert_with(|| nm.to_string());
        }
    }

    let sp = norm_sport(default_sport);
    let mut offers = Vec::new();

    for oc in outcomes_map.values() {
        if oc.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false)
            || !oc.get("displayed").and_then(|v| v.as_bool()).unwrap_or(true)
        {
            continue;
        }
        let oc_id = json_id_str(oc.get("id"));
        let mid = json_id_str(oc.get("marketId"));
        let eid = json_id_str(oc.get("eventId"));
        if oc_id.is_empty() || mid.is_empty() || eid.is_empty() {
            continue;
        }
        let Some(dec) = oc
            .get("oddsDecimal")
            .or_else(|| oc.get("priceDecimal"))
            .and_then(|v| v.as_f64())
        else {
            continue;
        };
        if !dec.is_finite() || dec <= 1.0001 {
            continue;
        }

        let Some(mkt) = markets_map.get(&mid) else { continue };
        if mkt.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
        }
        let Some(ev) = events_map.get(&eid) else { continue };
        if ev.get("suspended").and_then(|v| v.as_bool()).unwrap_or(false)
            || ev.get("outright").and_then(|v| v.as_bool()).unwrap_or(false)
        {
            continue;
        }

        let raw_mname = mkt
            .pointer("/name/default")
            .or_else(|| mkt.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let raw_mcname = mkt.get("marketCName").and_then(|v| v.as_str()).unwrap_or("").to_string();
        // Skip promotional early-payout variants (e.g. "Money Line 10Up") so standard ML marries cleanly
        if raw_mcname.contains("10up") || raw_mcname.contains("2up") || raw_mname.contains("Up") {
            continue;
        }

        let (fam, period) = classify_market_family(&raw_mcname, &raw_mname);
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

        let ev_raw_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let (home, away) = match (home_by_ev.get(&eid), away_by_ev.get(&eid)) {
            (Some(h), Some(a)) => (h.clone(), a.clone()),
            _ => {
                // Betway titles are typically "Home - Away"
                let (first, second) = split_matchup(&ev_raw_name);
                (first, second)
            }
        };
        if home.is_empty() && away.is_empty() {
            continue;
        }
        let ev_name = if !away.is_empty() && !home.is_empty() {
            format!("{away} @ {home}")
        } else {
            ev_raw_name
        };
        let start_iso = ev
            .get("startsAt")
            .or_else(|| ev.get("startDate"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let is_live = ev.get("started").and_then(|v| v.as_bool()).unwrap_or(false);
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let sel_name = oc
            .pointer("/name/default")
            .or_else(|| oc.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if sel_name.is_empty() {
            continue;
        }
        let hcp = oc
            .get("handicapDecimal")
            .and_then(|v| v.as_f64())
            .or_else(|| {
                if matches!(fam.as_str(), "spread" | "alt_spread" | "total" | "alt_total") {
                    mkt.get("handicap").and_then(|v| v.as_f64()).filter(|x| x.abs() > 1e-6)
                } else {
                    None
                }
            });

        let (pred, eq_mode) = if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
            let team_n = norm_team(&sel_name);
            if let Some(h) = hcp {
                (format!("TEAM:{team_n}:HCP:{h:+.2}"), "exact".to_string())
            } else {
                (format!("WIN:{team_n}"), "exact".to_string())
            }
        } else {
            parse_discrete_predicate(stat_name, &sel_name, hcp)
        };

        offers.push(CanonicalOffer {
            book: "betway".to_string(),
            sport: sp.clone(),
            league: default_league.to_string(),
            event_id_raw: eid,
            event_name: ev_name,
            away_team: away,
            home_team: home,
            start_time_utc: start_iso,
            is_live,
            market_id_raw: mid,
            raw_market_type: raw_mcname,
            raw_market_name: raw_mname,
            canonical_event_key: ev_key,
            canonical_market_family: fam.clone(),
            period,
            subject: if fam.starts_with("prop_") { norm_text(&sel_name) } else { "game".to_string() },
            canonical_predicate: pred,
            equiv_mode: eq_mode,
            settlement_rule: "incl_ot".to_string(),
            selection_raw: sel_name,
            selection_id_raw: oc_id,
            handicap: hcp,
            price_decimal: (dec * 10000.0).round() / 10000.0,
            price_american: decimal_to_american(dec),
            limit_usd: None,
            observed_at_ms: observed_ms,
        });
    }
    offers
}

pub async fn scrape_betway(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String, String)> = BETWAY_PAGES
        .iter()
        .map(|(u, s, l)| ((*u).to_string(), (*s).to_string(), (*l).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(url, sp, lg)| {
            let client = client.clone();
            async move {
                let resp = client
                    .get(&url)
                    .header("Accept", "text/html,application/xhtml+xml")
                    .header("Referer", "https://betway.com/g/en/sports")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(format!("HTTP {}", resp.status()).into());
                }
                let bs = resp.bytes().await?;
                let len = bs.len();
                let html = String::from_utf8_lossy(&bs);
                let blob = extract_flight_blob(&html);
                let objs = extract_event_objects(&blob);
                let offs = parse_betway_objects(&objs, &sp, &lg, observed_ms);
                Ok((sp, offs, len))
            }
        })
        .buffer_unordered(3)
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
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "betway".to_string(),
            engine: "betway".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if events.is_empty() { 0.0 } else { 100.0 },
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: 0,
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
    fn test_betway_flight_parser() {
        let obj = json!({
            "events": {
                "17625141": {
                    "id": 17625141,
                    "name": "Philadelphia 76ers - Dallas Mavericks",
                    "started": false,
                    "suspended": false,
                    "outright": false,
                    "startsAt": "2026-12-18T00:00:00.000Z"
                }
            },
            "markets": {
                "672157767": {
                    "id": 672157767,
                    "eventId": 17625141,
                    "name": { "default": "Money Line" },
                    "marketCName": "money-line",
                    "handicap": 0,
                    "suspended": false
                }
            },
            "outcomes": {
                "2739215433": {
                    "id": 2739215433i64,
                    "eventId": 17625141,
                    "marketId": 672157767,
                    "name": { "default": "Philadelphia 76ers" },
                    "teamCName": "--home-team-",
                    "oddsDecimal": 1.333,
                    "displayed": true,
                    "suspended": false
                },
                "2739215434": {
                    "id": 2739215434i64,
                    "eventId": 17625141,
                    "marketId": 672157767,
                    "name": { "default": "Dallas Mavericks" },
                    "teamCName": "--away-team-",
                    "oddsDecimal": 3.4,
                    "displayed": true,
                    "suspended": false
                }
            }
        });
        let offs = parse_betway_objects(&[obj], "basketball", "NBA", 1797500000000);
        assert_eq!(offs.len(), 2);
        assert_eq!(offs[0].book, "betway");
        assert_eq!(offs[0].event_name, "Dallas Mavericks @ Philadelphia 76ers");
    }
}
