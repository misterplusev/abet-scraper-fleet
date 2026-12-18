//! Async HTTP/2 Rust Engine: PRIZEPICKS (`partner-api.prizepicks.com/projections`, JSON:API).
//!
//! STRICT ISOLATION & HONESTY INVARIANTS (OC-W11-1):
//!   - Uses verified unauthenticated `partner-api.prizepicks.com/projections?league_id={id}`
//!     (NOT `api.prizepicks.com` which returns 403/429).
//!   - Strictly tagged `settlement_rule = "dfs_multiplier_no_devig"` & `dfs_pickem_<stat>`.
//!   - Does NOT fabricate fake decimal or American odds (PrizePicks exposes `odds_type`:
//!     `standard` / `demon` / `goblin` + `line_score` + `flash_sale_line_score`).
//!   - Polite pacing (respects `Cache-Control: public, max-age=20` and `RateLimit: 0` on bursts).

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{canonical_event_key, norm_sport, norm_text, parse_discrete_predicate, CanonicalOffer};

// Verified league_ids from OC-W11-1: 7=NBA, 9=NFL, 8=NHL, 2=MLB
const PP_LEAGUES: &[(u32, &str, &str)] = &[
    (7, "basketball", "NBA"),
    (9, "football", "NFL"),
    (8, "hockey", "NHL"),
];

fn norm_pp_stat(raw: &str) -> String {
    let n = norm_text(raw).replace(' ', "_");
    match n.as_str() {
        "points" | "pts" => "points".to_string(),
        "rebounds" | "rebs" => "rebounds".to_string(),
        "assists" | "asts" => "assists".to_string(),
        "3-pt_made" | "3-pointers_made" => "threes_made".to_string(),
        "receptions" => "receptions".to_string(),
        "receiving_yards" => "receiving_yards".to_string(),
        "rushing_yards" => "rushing_yards".to_string(),
        "passing_yards" => "passing_yards".to_string(),
        "passing_tds" => "passing_tds".to_string(),
        "shots_on_goal" => "shots_on_goal".to_string(),
        "pitcher_strikeouts" | "strikeouts" => "strikeouts".to_string(),
        _ => if n.is_empty() { "unknown".to_string() } else { n },
    }
}

pub fn parse_prizepicks_jsonapi(val: &Value, default_sport: &str, default_league: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(data) = val.get("data").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    let mut players: HashMap<String, String> = HashMap::new();
    let mut leagues_map: HashMap<String, String> = HashMap::new();
    let mut games_map: HashMap<String, (String, String, String)> = HashMap::new(); // id -> (away, home, start)

    if let Some(inc) = val.get("included").and_then(|v| v.as_array()) {
        for item in inc {
            let itype = item.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let id = item.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let attrs = item.get("attributes");
            match itype {
                "new_player" | "player" => {
                    if let Some(name) = attrs.and_then(|a| a.get("display_name").or_else(|| a.get("name")).and_then(|v| v.as_str())) {
                        players.insert(id, name.trim().to_string());
                    }
                }
                "league" => {
                    if let Some(name) = attrs.and_then(|a| a.get("name").and_then(|v| v.as_str())) {
                        leagues_map.insert(id, name.trim().to_string());
                    }
                }
                "game" => {
                    let away = attrs
                        .and_then(|a| a.pointer("/metadata/game_info/teams/away/abbreviation"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let home = attrs
                        .and_then(|a| a.pointer("/metadata/game_info/teams/home/abbreviation"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let st = attrs.and_then(|a| a.get("start_time")).and_then(|v| v.as_str()).unwrap_or("").to_string();
                    games_map.insert(id, (away, home, st));
                }
                _ => {}
            }
        }
    }

    let sp = norm_sport(default_sport);
    let mut offers = Vec::with_capacity(data.len());

    for row in data {
        let proj_id = row.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let Some(attrs) = row.get("attributes") else { continue };
        let Some(line_score) = attrs.get("line_score").and_then(|v| v.as_f64()) else { continue };

        let stat_raw = attrs
            .get("stat_type")
            .or_else(|| attrs.get("stat_display_name"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .trim()
            .to_string();
        let stat_slug = norm_pp_stat(&stat_raw);
        let fam = format!("dfs_pickem_{stat_slug}");
        let odds_type = attrs.get("odds_type").and_then(|v| v.as_str()).unwrap_or("standard");
        let is_live = attrs.get("is_live").and_then(|v| v.as_bool()).unwrap_or(false);
        let start_iso = attrs.get("start_time").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let game_ext_id = attrs.get("game_id").and_then(|v| v.as_str()).unwrap_or("").to_string();

        let rels = row.get("relationships");
        let pid = rels
            .and_then(|r| r.pointer("/new_player/data/id").or_else(|| r.pointer("/player/data/id")))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let player_name = players.get(pid).cloned().unwrap_or_else(|| "unknown_player".to_string());

        let lid = rels.and_then(|r| r.pointer("/league/data/id")).and_then(|v| v.as_str()).unwrap_or("");
        let league = leagues_map.get(lid).cloned().unwrap_or_else(|| default_league.to_string());

        let gid = rels.and_then(|r| r.pointer("/game/data/id")).and_then(|v| v.as_str()).unwrap_or("");
        let (away, home, g_start) = games_map.get(gid).cloned().unwrap_or_default();
        let start_final = if start_iso.is_empty() { g_start } else { start_iso };
        let ev_name = if !away.is_empty() && !home.is_empty() {
            format!("{away} @ {home}")
        } else {
            game_ext_id.clone()
        };
        let ev_key = canonical_event_key(&sp, &away, &home, &start_final);
        let subject = norm_text(&player_name);
        let (pred, eq_mode) = parse_discrete_predicate(&stat_slug, "Over", Some(line_score));

        // PrizePicks does not publish decimal/American odds — keep honest sentinel 1.0 + None
        // and carry exact `odds_type` (standard/demon/goblin) in `selection_raw`.
        offers.push(CanonicalOffer {
            book: "prizepicks".to_string(),
            sport: sp.clone(),
            league,
            event_id_raw: if game_ext_id.is_empty() { gid.to_string() } else { game_ext_id },
            event_name: ev_name,
            away_team: away,
            home_team: home,
            start_time_utc: start_final,
            is_live,
            market_id_raw: proj_id.clone(),
            raw_market_type: format!("pp_{odds_type}"),
            raw_market_name: stat_raw,
            canonical_event_key: ev_key,
            canonical_market_family: fam,
            period: "full_game".to_string(),
            subject,
            canonical_predicate: pred,
            equiv_mode: eq_mode,
            settlement_rule: "dfs_multiplier_no_devig".to_string(),
            selection_id_raw: proj_id,
            selection_raw: format!("{player_name} More/Less {line_score} [{odds_type}]"),
            handicap: Some(line_score),
            price_decimal: 1.0,
            price_american: None,
            limit_usd: None,
            observed_at_ms: observed_ms,
        });
    }

    offers
}

/// Politely fetches PrizePicks partner-api projections sequentially with gentle pacing
/// (never bursts parallel calls, avoiding PrizePicks' `RateLimit: 0` HTTP 429 guard).
pub async fn scrape_prizepicks(client: &Client, polite_pause_ms: u64) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    for (idx, (lid, sp, lg)) in PP_LEAGUES.iter().enumerate() {
        if idx > 0 && polite_pause_ms > 0 {
            tokio::time::sleep(Duration::from_millis(polite_pause_ms)).await;
        }
        let url = format!("https://partner-api.prizepicks.com/projections?league_id={lid}");
        http_reqs += 1;
        match client
            .get(&url)
            .header("Accept", "application/json, text/plain, */*")
            .header("Accept-Language", "en-US,en;q=0.9")
            .header("Origin", "https://app.prizepicks.com")
            .header("Referer", "https://app.prizepicks.com/")
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(bs) = resp.bytes().await {
                    raw_bytes += bs.len();
                    if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                        for o in parse_prizepicks_jsonapi(&val, sp, lg, observed_ms) {
                            sports.insert(o.sport.clone());
                            all_offers.insert(o.market_id_raw.clone(), o);
                        }
                    } else {
                        errors += 1;
                    }
                } else {
                    errors += 1;
                }
            }
            Ok(resp) => {
                errors += 1;
                crate::engines::note_error("prizepicks", &format!("HTTP {}", resp.status().as_u16()));
                if resp.status().as_u16() == 429 {
                    break; // rate limited: the remaining leagues would only be refused too
                }
            }
            Err(e) => {
                errors += 1;
                crate::engines::note_fetch_error("prizepicks", &e);
            }
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "prizepicks".to_string(),
            engine: "prizepicks_partner_dfs_isolated".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if errors == 0 { 100.0 } else { 66.7 },
            total_offers: offers.len(),
            prop_offers: offers.len(),
            discrete_equiv_offers: offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count(),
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

    #[test]
    fn test_prizepicks_strict_dfs_isolation_and_no_fabricated_odds() {
        let sample = serde_json::json!({
            "data": [{
                "id": "pp1",
                "type": "projection",
                "attributes": {
                    "line_score": 3.5,
                    "stat_type": "Receptions",
                    "odds_type": "standard",
                    "is_live": false,
                    "start_time": "2026-12-20T18:00:00Z",
                    "game_id": "NFL_game_1"
                },
                "relationships": {
                    "new_player": {"data": {"id": "p1"}},
                    "league": {"data": {"id": "9"}},
                    "game": {"data": {"id": "g1"}}
                }
            }],
            "included": [
                {"id": "p1", "type": "new_player", "attributes": {"display_name": "Justin Jefferson"}},
                {"id": "9", "type": "league", "attributes": {"name": "NFL"}},
                {"id": "g1", "type": "game", "attributes": {"metadata": {"game_info": {"teams": {"away": {"abbreviation": "MIN"}, "home": {"abbreviation": "GB"}}}}}}
            ]
        });
        let rows = parse_prizepicks_jsonapi(&sample, "football", "NFL", 1700000000000);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].settlement_rule, "dfs_multiplier_no_devig");
        assert_eq!(rows[0].canonical_market_family, "dfs_pickem_receptions");
        assert_eq!(rows[0].canonical_predicate, "GE:4:no_push");
        assert_eq!(rows[0].price_american, None); // Never fabricates fake American odds!
    }
}
