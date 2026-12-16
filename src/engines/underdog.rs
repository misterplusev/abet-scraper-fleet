//! High-Speed Async HTTP/2 Rust Engine: UNDERDOG FANTASY DFS PICK'EM (`api.underdogfantasy.com/v1/over_under_lines`).
//!
//! STRICT ISOLATION INVARIANT (OC-W5-3 / OC-W6-3):
//!   Every emitted row is explicitly tagged:
//!     - `settlement_rule = "dfs_multiplier_no_devig"`
//!     - `canonical_market_family = "dfs_pickem_<stat_slug>"`
//!   Because `canonical_offer_key` embeds `settlement_rule`, DFS multiplier legs can NEVER
//!   contaminate 2-way sportsbook de-vig consensus math, while still preserving exact
//!   discrete integer equivalence (`Over 3.5 === 4+`) for cross-book prop comparison!

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, norm_sport, norm_text, parse_discrete_predicate,
    split_matchup, CanonicalOffer,
};

const UNDERDOG_V1_URL: &str = "https://api.underdogfantasy.com/v1/over_under_lines";
const UNDERDOG_WEB_APP_VERSION: &str = "20261210143613";

fn map_underdog_league(raw: &str) -> (&'static str, String) {
    match raw.trim().to_ascii_uppercase().as_str() {
        "NBA" => ("basketball", "NBA".to_string()),
        "CBB" | "NCAAB" => ("basketball", "NCAAB".to_string()),
        "NFL" => ("football", "NFL".to_string()),
        "CFB" | "NCAAF" => ("football", "NCAAF".to_string()),
        "MLB" => ("baseball", "MLB".to_string()),
        "NHL" | "PWHL" => ("hockey", "NHL".to_string()),
        "FIFA" | "SOCCER" | "EPL" | "UCL" => ("soccer", "SOCCER".to_string()),
        "TENNIS" => ("tennis", "TENNIS".to_string()),
        "PGA" | "GOLF" => ("golf", "GOLF".to_string()),
        "MMA" | "UFC" => ("mma", "MMA".to_string()),
        "CS" | "ESPORTS" | "LOL" | "VAL" => ("esports", "ESPORTS".to_string()),
        other => ("other", if other.is_empty() { "UNKNOWN".to_string() } else { other.to_string() }),
    }
}

fn norm_stat_slug(raw: &str) -> String {
    let n = norm_text(raw).replace(' ', "_");
    match n.as_str() {
        "pts" | "points" => "points".to_string(),
        "rebs" | "rebounds" => "rebounds".to_string(),
        "asts" | "assists" => "assists".to_string(),
        "3-pointers_made" | "three_pointers_made" | "3pm" => "threes_made".to_string(),
        "receptions" => "receptions".to_string(),
        "receiving_yards" => "receiving_yards".to_string(),
        "rushing_yards" => "rushing_yards".to_string(),
        "passing_yards" => "passing_yards".to_string(),
        "passing_tds" | "passing_touchdowns" => "passing_tds".to_string(),
        "shots_on_goal" => "shots_on_goal".to_string(),
        "strikeouts" | "pitcher_strikeouts" => "strikeouts".to_string(),
        "hits" => "hits".to_string(),
        "total_bases" => "total_bases".to_string(),
        _ => if n.is_empty() { "unknown".to_string() } else { n },
    }
}

pub fn parse_underdog_v1(val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(lines) = val.get("over_under_lines").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    let index_by_id = |field: &str| -> HashMap<String, &Value> {
        let mut m = HashMap::new();
        if let Some(arr) = val.get(field).and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(id) = item.get("id") {
                    let k = id.as_str().map(|s| s.to_string()).unwrap_or_else(|| id.to_string());
                    m.insert(k, item);
                }
            }
        }
        m
    };

    let appearances = index_by_id("appearances");
    let games = index_by_id("games");
    let solo_games = index_by_id("solo_games");
    let players = index_by_id("players");

    let mut offers = Vec::with_capacity(lines.len() * 2);

    for line in lines {
        let Some(ou) = line.get("over_under") else { continue };
        let Some(app_stat) = ou.get("appearance_stat") else { continue };
        let app_id = app_stat.get("appearance_id").and_then(|v| v.as_str()).unwrap_or("");
        let Some(appearance) = appearances.get(app_id) else { continue };

        let match_id = appearance
            .get("match_id")
            .or_else(|| app_stat.get("match_id"))
            .map(|v| v.as_str().map(|s| s.to_string()).unwrap_or_else(|| v.to_string()))
            .unwrap_or_default();

        let ctx = games.get(&match_id).or_else(|| solo_games.get(&match_id));
        let src_league = ctx
            .and_then(|g| g.get("sport_id").or_else(|| g.get("sport_name")).and_then(|v| v.as_str()))
            .unwrap_or("");
        let (sp_str, league) = map_underdog_league(src_league);
        let sp = norm_sport(sp_str);

        let title = ctx
            .and_then(|g| {
                g.get("full_team_names_title")
                    .or_else(|| g.get("abbreviated_title"))
                    .or_else(|| g.get("title"))
                    .and_then(|v| v.as_str())
            })
            .unwrap_or("")
            .to_string();
        let (away, home) = split_matchup(&title);
        let start_iso = ctx
            .and_then(|g| g.get("scheduled_at").or_else(|| g.get("updated_at")).and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();

        let player_id = appearance
            .get("player_id")
            .map(|v| v.as_str().map(|s| s.to_string()).unwrap_or_else(|| v.to_string()))
            .unwrap_or_default();
        let player_name = players
            .get(&player_id)
            .map(|p| {
                let f = p.get("first_name").and_then(|v| v.as_str()).unwrap_or("").trim();
                let l = p.get("last_name").and_then(|v| v.as_str()).unwrap_or("").trim();
                format!("{f} {l}").trim().to_string()
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown_player".to_string());

        let stat_raw = app_stat
            .get("display_stat")
            .or_else(|| app_stat.get("stat"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .trim()
            .to_string();
        let stat_slug = norm_stat_slug(&stat_raw);
        let fam = format!("dfs_pickem_{stat_slug}");

        let stat_val = line
            .get("stat_value")
            .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()));
        let Some(hcp) = stat_val else { continue };

        let line_id = line
            .get("stable_id")
            .or_else(|| line.get("id"))
            .map(|v| v.as_str().map(|s| s.to_string()).unwrap_or_else(|| v.to_string()))
            .unwrap_or_default();
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);
        let subject = norm_text(&player_name);

        let Some(options) = line.get("options").and_then(|v| v.as_array()) else { continue };
        for opt in options {
            let choice = opt
                .get("choice")
                .or_else(|| opt.get("choice_display"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let dir = match choice.as_str() {
                "higher" | "over" => "Over",
                "lower" | "under" => "Under",
                _ => continue,
            };

            // Underdog payout_multiplier (e.g. 1.0 = standard 2-pick ~1.732 implied, or boosted/discounted multiplier).
            // Store honest decimal proxy `1.732 * mult` (clearly marked `dfs_multiplier_no_devig` so NEVER fed to 2-way de-vig).
            let mult = opt
                .get("payout_multiplier")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()))
                .unwrap_or(1.0);
            let dec = (1.73205 * mult).max(1.01);

            let (pred, eq_mode) = parse_discrete_predicate(&stat_slug, dir, Some(hcp));
            let sel_raw = format!("{player_name} {dir} {hcp} ({mult:.2}x)");

            offers.push(CanonicalOffer {
                book: "underdog".to_string(),
                sport: sp.clone(),
                league: league.clone(),
                event_id_raw: match_id.clone(),
                event_name: title.clone(),
                away_team: away.clone(),
                home_team: home.clone(),
                start_time_utc: start_iso.clone(),
                is_live: false,
                market_id_raw: line_id.clone(),
                raw_market_type: "pickem_leg".to_string(),
                raw_market_name: stat_raw.clone(),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: fam.clone(),
                period: "full_game".to_string(),
                subject: subject.clone(),
                canonical_predicate: pred,
                equiv_mode: eq_mode,
                settlement_rule: "dfs_multiplier_no_devig".to_string(),
                selection_id_raw: opt.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_else(|| format!("{line_id}:{dir}")),
                selection_raw: sel_raw,
                handicap: Some(hcp),
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: decimal_to_american(dec),
                limit_usd: None,
                observed_at_ms: observed_ms,
            });
        }
    }

    offers
}

pub async fn scrape_underdog(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    let mut offers = Vec::new();

    match client
        .get(UNDERDOG_V1_URL)
        .timeout(Duration::from_secs(25))
        .header("Accept", "application/json, text/plain, */*")
        .header("Origin", "https://app.underdogsports.com")
        .header("Referer", "https://app.underdogsports.com/")
        .header("X-Client-Version", UNDERDOG_WEB_APP_VERSION)
        .send()
        .await
    {
        Ok(resp) => {
            if resp.status().is_success() {
                if let Ok(bs) = resp.bytes().await {
                    raw_bytes = bs.len();
                    if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                        offers = parse_underdog_v1(&val, observed_ms);
                    } else {
                        errors += 1;
                    }
                } else {
                    errors += 1;
                }
            } else {
                errors += 1;
            }
        }
        Err(_) => errors += 1,
    }

    let sports: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "underdog".to_string(),
            engine: "underdog_v1_dfs_isolated".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: 1,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if errors == 0 { 100.0 } else { 0.0 },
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
    fn test_underdog_strict_dfs_isolation_and_discrete_equiv() {
        let sample = serde_json::json!({
            "appearances": [{"id": "app1", "match_id": "g1", "player_id": "p1"}],
            "games": [{"id": "g1", "sport_id": "NFL", "full_team_names_title": "Buffalo Bills @ Green Bay Packers", "scheduled_at": "2026-12-20T18:00:00Z"}],
            "solo_games": [],
            "players": [{"id": "p1", "first_name": "Christian", "last_name": "McCaffrey"}],
            "over_under_lines": [{
                "id": "l1",
                "stable_id": "st1",
                "stat_value": "3.5",
                "over_under": {"appearance_stat": {"appearance_id": "app1", "display_stat": "Receptions"}},
                "options": [
                    {"choice": "higher", "payout_multiplier": "1.0"},
                    {"choice": "lower", "payout_multiplier": "1.0"}
                ]
            }]
        });
        let rows = parse_underdog_v1(&sample, 1700000000000);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.settlement_rule == "dfs_multiplier_no_devig"));
        assert!(rows.iter().all(|r| r.canonical_market_family == "dfs_pickem_receptions"));
        let over = rows.iter().find(|r| r.selection_raw.contains("Over")).unwrap();
        assert_eq!(over.canonical_predicate, "GE:4:no_push");
        assert_eq!(over.equiv_mode, "discrete_equiv");
    }
}
