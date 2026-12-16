//! High-Speed Async HTTP/2 Rust Engine: BETR AUSTRALIA (`www.betr.com.au` `__NEXT_DATA__` JSON).
//!
//! Verified live in OC-W11-2 (`1.0s`, `758 KB`, 1 single unauthenticated GET!):
//!   Extracts `<script id="__NEXT_DATA__">` JSON -> `props.pageProps.nextToSports.MasterCategories[]`
//!   -> `Categories[].MasterEvents[].Markets[]` (`Price`, `Points`, `OutcomeName`, `MarketTypeCode`).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

fn extract_next_data_json(html: &str) -> Option<Value> {
    let marker = r#"id="__NEXT_DATA__""#;
    let idx = html.find(marker)?;
    let start_tag_end = html[idx..].find('>')? + idx + 1;
    let end_tag = html[start_tag_end..].find("</script>")? + start_tag_end;
    serde_json::from_str(&html[start_tag_end..end_tag]).ok()
}

pub fn parse_betr_next_data(val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(master_cats) = val
        .pointer("/props/pageProps/nextToSports/MasterCategories")
        .and_then(|v| v.as_array())
    else {
        return Vec::new();
    };
    let mut offers = Vec::new();

    for mc in master_cats {
        let sport_name = mc.get("MasterCategoryName").and_then(|v| v.as_str()).unwrap_or("other");
        let sp = norm_sport(sport_name);
        let Some(cats) = mc.get("Categories").and_then(|v| v.as_array()) else { continue };
        for cat in cats {
            let league = cat.get("CategoryName").and_then(|v| v.as_str()).unwrap_or(sport_name).to_string();
            let Some(mevs) = cat.get("MasterEvents").and_then(|v| v.as_array()) else { continue };
            for mev in mevs {
                let ev_id = json_id_str(mev.get("MasterEventId"));
                let ev_name = mev.get("MasterEventName").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let start_iso = mev
                    .get("MinAdvertisedStartTime")
                    .or_else(|| mev.get("MaxAdvertisedStartTime"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let (away, home) = split_matchup(&ev_name);
                let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

                let Some(mkts) = mev.get("Markets").and_then(|v| v.as_array()) else { continue };
                for m in mkts {
                    let dec = m.get("Price").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    if dec <= 1.0001 {
                        continue;
                    }
                    let mid = json_id_str(m.get("FixedMarketId").or_else(|| m.get("EventId")));
                    let mcode = m.get("MarketTypeCode").and_then(|v| v.as_str()).unwrap_or("").to_string();
                    let mdesc = m.get("MarketDesc").and_then(|v| v.as_str()).unwrap_or(&mcode).to_string();
                    let sel_raw = m.get("OutcomeName").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                    let hcp = m.get("Points").and_then(|v| v.as_f64()).filter(|&x| x.abs() > 1e-6);

                    let (fam, period) = match mcode.as_str() {
                        "WIN" => ("moneyline".to_string(), "full_game".to_string()),
                        "HANDICAP" | "LINE" => ("spread".to_string(), "full_game".to_string()),
                        "TOTAL" => ("total".to_string(), "full_game".to_string()),
                        _ => classify_market_family(&mcode, &mdesc),
                    };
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
                        book: "betr_au".to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live: false,
                        market_id_raw: mid.clone(),
                        raw_market_type: mcode,
                        raw_market_name: mdesc,
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: fam,
                        period,
                        subject,
                        canonical_predicate: pred,
                        equiv_mode: eq_mode,
                        settlement_rule: "incl_ot".to_string(),
                        selection_id_raw: if mid.is_empty() || sel_raw.is_empty() { String::new() } else { format!("{mid}:{sel_raw}") },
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

pub async fn scrape_betr_au(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut sports: HashSet<String> = HashSet::new();

    match client
        .get("https://www.betr.com.au/")
        .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(bs) = resp.bytes().await {
                raw_bytes = bs.len();
                let html = String::from_utf8_lossy(&bs);
                if let Some(val) = extract_next_data_json(&html) {
                    for o in parse_betr_next_data(&val, observed_ms) {
                        sports.insert(o.sport.clone());
                        all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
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
            book: "betr_au".to_string(),
            engine: "betr_au_next_data".to_string(),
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
