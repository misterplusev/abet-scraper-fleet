//! Book Engine #7 (Pure Rust Async HTTP/2): ProphetX Public Exchange (Uncached <5s + Live $ Liquidity!).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, norm_sport, norm_team, norm_text,
    parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const PX_BASE: &str = "https://cash.api.prophetx.co/trade/public/api";

fn american_to_dec(odds: f64) -> Option<f64> {
    if !odds.is_finite() || odds.abs() < 100.0 {
        return None;
    }
    if odds > 0.0 {
        Some(1.0 + odds / 100.0)
    } else {
        Some(1.0 + 100.0 / odds.abs())
    }
}

fn strip_trailing_odds(name: &str) -> String {
    // e.g. "Matteo Covato +101" or "Buffalo Bills -3.5 -110" -> strip trailing American odds token
    let toks: Vec<&str> = name.split_whitespace().collect();
    if toks.len() >= 2 {
        let last = toks[toks.len() - 1];
        if (last.starts_with('+') || last.starts_with('-')) && last[1..].chars().all(|c| c.is_ascii_digit()) {
            return toks[..toks.len() - 1].join(" ");
        }
    }
    name.to_string()
}

fn parse_px_event_markets(ev: &Value, mkts_val: &Value, observed_ms: i64) -> Vec<CanonicalOffer> {
    let ev_id = ev
        .get("event_id")
        .or_else(|| ev.get("id"))
        .map(|v| v.to_string())
        .unwrap_or_default();
    let ev_name = ev
        .get("name")
        .or_else(|| ev.get("displayName"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let (away, home) = split_matchup(&ev_name);
    let sport_raw = ev.pointer("/sport/name").and_then(|v| v.as_str()).unwrap_or("other");
    let sp = norm_sport(sport_raw);
    let league = ev
        .pointer("/tournament/name")
        .and_then(|v| v.as_str())
        .unwrap_or(sport_raw)
        .to_string();
    let start_iso = ev.get("scheduled").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let is_live = ev
        .get("status")
        .and_then(|v| v.as_str())
        .map(|s| s.eq_ignore_ascii_case("live") || s.eq_ignore_ascii_case("in_play"))
        .unwrap_or(false);
    let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

    let Some(markets) = mkts_val.pointer("/data/markets").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut offers = Vec::new();

    for m in markets {
        if !m.get("status").and_then(|v| v.as_str()).unwrap_or("active").eq_ignore_ascii_case("active") {
            continue;
        }
        let mid = m.get("id").map(|v| v.to_string()).unwrap_or_default();
        let raw_mtype = m.get("type").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let raw_mname = m.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let (fam, period) = classify_market_family(&raw_mtype, &raw_mname);
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
        let rule = if fam == "moneyline_3way" { "3way_reg" } else { "incl_ot" }.to_string();

        let Some(sel_groups) = m.get("selections").and_then(|v| v.as_array()) else {
            continue;
        };
        for grp in sel_groups {
            let Some(ladder) = grp.as_array() else { continue };
            // Take best odds level on this outcome ladder
            let mut best_entry: Option<(&Value, f64, i32)> = None;
            for item in ladder {
                let Some(amer) = item.get("odds").and_then(|v| v.as_f64()) else { continue };
                let Some(dec) = american_to_dec(amer) else { continue };
                if best_entry.map(|(_, d, _)| dec > d).unwrap_or(true) {
                    best_entry = Some((item, dec, amer.round() as i32));
                }
            }
            let Some((best, dec, amer)) = best_entry else { continue };
            let raw_name = best.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
            let clean_sel = strip_trailing_odds(raw_name);
            let mut hcp = best.get("line").and_then(|v| v.as_f64());
            if hcp == Some(0.0) && matches!(fam.as_str(), "moneyline" | "moneyline_3way") {
                hcp = None;
            }
            let liq = best
                .get("value")
                .or_else(|| best.get("stake"))
                .and_then(|v| v.as_f64())
                .filter(|&x| x > 0.0)
                .map(|x| (x * 100.0).round() / 100.0);

            let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                "game".to_string()
            } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                norm_team(&clean_sel)
            } else {
                let n = norm_text(&clean_sel);
                if n.is_empty() { "game".to_string() } else { n }
            };
            let (pred, eq_mode) = parse_discrete_predicate(stat_name, &clean_sel, hcp);

            offers.push(CanonicalOffer {
                book: "prophetx".to_string(),
                sport: sp.clone(),
                league: league.clone(),
                event_id_raw: ev_id.clone(),
                event_name: ev_name.clone(),
                away_team: away.clone(),
                home_team: home.clone(),
                start_time_utc: start_iso.clone(),
                is_live,
                market_id_raw: format!("{ev_id}:{mid}"),
                raw_market_type: raw_mtype.clone(),
                raw_market_name: raw_mname.clone(),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: fam.clone(),
                period: period.clone(),
                subject,
                canonical_predicate: pred,
                equiv_mode: eq_mode,
                settlement_rule: rule.clone(),
                selection_id_raw: best.get("line_id").or_else(|| best.get("id")).map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_else(|| format!("{mid}:{clean_sel}")),
                selection_raw: clean_sel,
                handicap: hcp,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: Some(amer),
                limit_usd: liq,
                observed_at_ms: observed_ms,
            });
        }
    }
    offers
}

pub async fn scrape_prophetx(client: &Client, max_events: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let mut events_list: Vec<Value> = Vec::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;

    for kind in ["live", "upcoming"] {
        let url = format!("{PX_BASE}/v1/events?limit=100&type={kind}");
        if let Ok(resp) = client.get(&url).send().await {
            http_reqs += 1;
            if let Ok(bs) = resp.bytes().await {
                raw_bytes += bs.len();
                if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                    if let Some(arr) = val.get("data").and_then(|v| v.as_array()) {
                        events_list.extend(arr.iter().cloned());
                    }
                }
            }
        } else {
            errors += 1;
        }
    }

    // Deduplicate event IDs
    let mut seen_eids: HashSet<String> = HashSet::new();
    let mut targets: Vec<Value> = Vec::new();
    for ev in events_list {
        let eid = ev.get("event_id").or_else(|| ev.get("id")).map(|v| v.to_string()).unwrap_or_default();
        if !eid.is_empty() && seen_eids.insert(eid) {
            targets.push(ev);
        }
        if targets.len() >= max_events {
            break;
        }
    }

    let up_total = targets.len();
    let results: Vec<_> = stream::iter(targets)
        .map(|ev| {
            let client = client.clone();
            async move {
                let eid = ev.get("event_id").or_else(|| ev.get("id")).map(|v| v.to_string()).unwrap_or_default();
                let url = format!("{PX_BASE}/v2/events/{eid}/markets");
                let resp = client.get(&url).send().await?;
                let bs = resp.bytes().await?;
                let len = bs.len();
                let mkts: Value = serde_json::from_slice(&bs)?;
                let offs = parse_px_event_markets(&ev, &mkts, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((offs, len))
            }
        })
        .buffer_unordered(16)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    for r in results {
        match r {
            Ok((offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                for o in offs {
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let sports: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "prophetx".to_string(),
            engine: "prophetx_clob".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: Some(up_total),
            captured_events: events.len(),
            completeness_pct: 100.0,
            total_offers: offers.len(),
            prop_offers: offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count(),
            discrete_equiv_offers: offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count(),
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
