//! High-Speed Async HTTP/2 Rust Engine: FLIFF SOCIAL SPORTSBOOK (`herald-2.app.getfliff.com`).
//!
//! Verified live in OC-W11-2 (`POST /fc_mobile_api_public`, `1.14 MB`, `491` selections, zero auth!).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

fn fliff_sport_from_code(code: u64) -> (&'static str, &'static str) {
    match code % 1000 {
        202 | 302 => ("football", "NFL"),
        209 | 309 => ("football", "NCAAF"),
        204 | 304 => ("basketball", "NBA"),
        205 | 305 | 306 => ("basketball", "NCAAB"),
        207 | 307 => ("hockey", "NHL"),
        206 => ("tennis", "TENNIS"),
        203 | 303 => ("baseball", "MLB"),
        401 | 499 | 301 | 399 => ("soccer", "SOCCER"),
        _ => ("other", "FLIFF"),
    }
}

fn parse_fliff_subfeeds(arr: &[Value], is_live: bool, observed_ms: i64) -> Vec<CanonicalOffer> {
    let mut offers = Vec::new();
    for sf in arr {
        let sf_code = sf.get("subfeed_code").and_then(|v| v.as_u64()).unwrap_or(0);
        let (sp_str, lg_str) = fliff_sport_from_code(sf_code);
        let sp = norm_sport(sp_str);

        let Some(mups) = sf.get("market_updates").and_then(|v| v.as_array()) else { continue };
        for mu in mups {
            let cfkey = mu.get("conflict_fkey").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let Some(groups) = mu.get("groups").and_then(|v| v.as_array()) else { continue };
            for grp in groups {
                let gkey = grp.get("group_fkey").and_then(|v| v.as_str()).unwrap_or("");
                let Some(props) = grp.get("proposals").and_then(|v| v.as_array()) else { continue };
                for p in props {
                    let dec = p.get("eu_coeff").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    if dec <= 1.0001 {
                        continue;
                    }
                    let am = p.get("coeff").and_then(|v| v.as_i64()).map(|x| x as i32).or_else(|| decimal_to_american(dec));
                    let ev_info = p.get("t_121_event_info").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let mname = p.get("t_131_market_name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let sel_raw = p.get("t_141_selection_name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let mid = p.get("market_fkey").and_then(|v| v.as_str()).unwrap_or(gkey).to_string();
                    let hcp = p
                        .get("t_142_selection_param_1")
                        .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()));

                    let (away, home) = split_matchup(&ev_info);
                    let ev_key = canonical_event_key(&sp, &away, &home, "");
                    let (fam, period) = classify_market_family(&mname, &mname);
                    let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

                    let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                        "game".to_string()
                    } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                        norm_team(&sel_raw)
                    } else {
                        let n = norm_text(&sel_raw);
                        if n.is_empty() { "game".to_string() } else { n }
                    };
                    let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);

                    offers.push(CanonicalOffer {
                        book: "fliff".to_string(),
                        sport: sp.clone(),
                        league: lg_str.to_string(),
                        event_id_raw: if cfkey.is_empty() { mid.clone() } else { cfkey.clone() },
                        event_name: ev_info,
                        away_team: away,
                        home_team: home,
                        start_time_utc: String::new(),
                        is_live,
                        market_id_raw: mid,
                        raw_market_type: mname.clone(),
                        raw_market_name: mname,
                        canonical_event_key: ev_key,
                        canonical_market_family: fam,
                        period,
                        subject,
                        canonical_predicate: pred,
                        equiv_mode: eq_mode,
                        settlement_rule: "incl_ot".to_string(),
                        selection_id_raw: p.get("proposal_fkey").or_else(|| p.get("fkey")).and_then(|v| v.as_str()).map(|s| s.to_string()).unwrap_or_else(|| format!("{}:{}", gkey, sel_raw)),
                        selection_raw: sel_raw,
                        handicap: hcp,
                        price_decimal: (dec * 10000.0).round() / 10000.0,
                        price_american: am,
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }
        }
    }
    offers
}

pub async fn scrape_fliff(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    let body = serde_json::json!({
        "header": {
            "device_x_id": "ios.00000000-0000-0000-0000-000000000000",
            "app_x_version": "5.10.3.271",
            "app_install_token": "",
            "auth_token": "",
            "conn_id": 3,
            "platform": "prod",
            "usa_state_code": "AZ",
            "xtag": "meta_3",
            "country_code": "US"
        },
        "invocation": {
            "request": {
                "__object_class_name": "FCM__Public_Feed_Sync__Request",
                "code": 3054,
                "subfeed_meta": {
                    "packed_subfeed_revisions": [],
                    "focused_channel_id": -333,
                    "focused_conflict_fkey": "",
                    "focused_player_fkey": "",
                    "focused_ticket_conflict_fkeys": [],
                    "focused_ticket_proposal_fkeys": [],
                    "focused_ticket_data": []
                }
            }
        },
        "x_invocations": null,
        "x_sb_meta": {
            "sb_config_version": 8085,
            "sb_user_profile_version": -1,
            "sb_user_profile_meta": null
        }
    });

    match client
        .post("https://herald-2.app.getfliff.com/fc_mobile_api_public")
        .header("Accept", "application/json, text/plain, */*")
        .header("Content-Type", "application/json")
        .header("User-Agent", "Fliff/5 CFNetwork/3826.600.41 Darwin/24.6.0")
        .json(&body)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(bs) = resp.bytes().await {
                raw_bytes = bs.len();
                if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                    if let Some(pre) = val.pointer("/x_slots/prematch_subfeeds_updates").and_then(|v| v.as_array()) {
                        for o in parse_fliff_subfeeds(pre, false, observed_ms) {
                            sports.insert(o.sport.clone());
                            all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                        }
                    }
                    if let Some(live) = val.pointer("/x_slots/inplay_subfeeds_updates").and_then(|v| v.as_array()) {
                        for o in parse_fliff_subfeeds(live, true, observed_ms) {
                            sports.insert(o.sport.clone());
                            all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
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

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "fliff".to_string(),
            engine: "fliff_herald2_public".to_string(),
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
