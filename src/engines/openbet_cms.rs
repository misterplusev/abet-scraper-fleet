//! Shared-Oddsmaker Async HTTP/2 Rust Engine: ENTAIN / OPENBET CMS (`openbet_entain_cms_fsc_v1`).
//!
//! Proven identical wire schema across 2 live UK brands in OC-W11-1 (`~400ms`, main Money Line / 3-Way markets):
//!   - `coral`     (`https://cms.coral.co.uk/cms/api/bma/fsc/{page_id}`)
//!   - `ladbrokes` (`https://cms-prod.ladbrokes.com/cms/api/ladbrokes/fsc/{page_id}`)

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

#[derive(Debug, Clone)]
pub struct EntainCmsBrand {
    pub book_name: &'static str,
    pub fsc_base: &'static str,
    pub origin: &'static str,
    pub referer: &'static str,
}

pub const ENTAIN_CMS_BRANDS: &[EntainCmsBrand] = &[
    EntainCmsBrand {
        book_name: "coral",
        fsc_base: "https://cms.coral.co.uk/cms/api/bma/fsc",
        origin: "https://sports.coral.co.uk",
        referer: "https://sports.coral.co.uk/",
    },
    EntainCmsBrand {
        book_name: "ladbrokes",
        fsc_base: "https://cms-prod.ladbrokes.com/cms/api/ladbrokes/fsc",
        origin: "https://www.ladbrokes.com",
        referer: "https://www.ladbrokes.com/en/sports",
    },
];

// Verified page_ids: 1=American Football, 5=Baseball, 6=Basketball, 16=Soccer, 22=Ice Hockey, 34=Tennis
const CMS_PAGES: &[(u32, &str)] = &[
    (1, "football"),
    (5, "baseball"),
    (6, "basketball"),
    (16, "soccer"),
    (22, "hockey"),
    (34, "tennis"),
];

fn extract_cms_events(val: &Value) -> Vec<&Value> {
    let mut evs = Vec::new();
    let Some(modules) = val.get("modules").and_then(|v| v.as_array()) else {
        return evs;
    };
    for m in modules {
        let Some(data) = m.get("data").and_then(|v| v.as_array()) else { continue };
        for item in data {
            if item.get("markets").is_some() {
                evs.push(item);
            }
            if let Some(by_type) = item.get("eventsByTypeName").and_then(|v| v.as_array()) {
                for grp in by_type {
                    if let Some(inner) = grp.get("events").and_then(|v| v.as_array()) {
                        for e in inner {
                            evs.push(e);
                        }
                    }
                }
            }
        }
    }
    evs
}

fn parse_cms_page(book: &str, val: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let mut offers = Vec::new();
    for ev in extract_cms_events(val) {
        let status = ev.get("eventStatusCode").and_then(|v| v.as_str()).unwrap_or("A");
        if status != "A" {
            continue;
        }
        let ev_id = ev.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
        let ev_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let start_iso = ev.get("startTime").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let is_live = ev.get("eventIsLive").and_then(|v| v.as_bool()).unwrap_or(false);
        let sport_raw = ev
            .get("categoryCode")
            .or_else(|| ev.get("categoryName"))
            .and_then(|v| v.as_str())
            .unwrap_or(default_sport);
        let sp = norm_sport(sport_raw);
        let league = ev.get("typeName").and_then(|v| v.as_str()).unwrap_or(default_sport).to_string();

        let mut home = ev.pointer("/comments/teams/home/name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let mut away = ev.pointer("/comments/teams/away/name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        if home.is_empty() && away.is_empty() {
            let (a, b) = split_matchup(&ev_name);
            home = a;
            away = b;
        }
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let Some(mkts) = ev.get("markets").and_then(|v| v.as_array()) else { continue };
        for mkt in mkts {
            if mkt.get("marketStatusCode").and_then(|v| v.as_str()).unwrap_or("A") != "A" {
                continue;
            }
            let mid = mkt.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
            let mname = mkt.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let tmpl = mkt.get("templateMarketName").and_then(|v| v.as_str()).unwrap_or(&mname).to_string();
            let (fam, period) = classify_market_family(&tmpl, &mname);
            let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
            let rule = if fam == "moneyline_3way" {
                "3way_reg"
            } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                "reg_90m"
            } else {
                "incl_ot"
            }
            .to_string();

            let Some(outs) = mkt.get("outcomes").and_then(|v| v.as_array()) else { continue };
            for out in outs {
                if out.get("outcomeStatusCode").and_then(|v| v.as_str()).unwrap_or("A") != "A" {
                    continue;
                }
                let Some(price) = out.get("prices").and_then(|v| v.as_array()).and_then(|a| a.first()) else {
                    continue;
                };
                let dec = price
                    .get("priceDec")
                    .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())))
                    .unwrap_or(0.0);
                if dec <= 1.0001 {
                    continue;
                }
                let am = price
                    .get("priceAmerican")
                    .and_then(|v| v.as_i64().map(|x| x as i32).or_else(|| v.as_str().and_then(|s| s.replace('+', "").parse::<i32>().ok())))
                    .or_else(|| decimal_to_american(dec));

                let sel_raw = out.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                let subject = if matches!(fam.as_str(), "moneyline" | "moneyline_3way") {
                    norm_team(&sel_raw)
                } else {
                    let n = norm_text(&sel_raw);
                    if n.is_empty() { "game".to_string() } else { n }
                };
                let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, None);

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
                    raw_market_type: tmpl.clone(),
                    raw_market_name: mname.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject,
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: rule.clone(),
                    selection_id_raw: out.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default(),
                    selection_raw: sel_raw,
                    handicap: None,
                    price_decimal: (dec * 10000.0).round() / 10000.0,
                    price_american: am,
                    limit_usd: None,
                    observed_at_ms: observed_ms,
                });
            }
        }
    }
    offers
}

pub async fn scrape_entain_cms(client: &Client, brand: &EntainCmsBrand) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let targets: Vec<(u32, String)> = CMS_PAGES.iter().map(|(p, s)| (*p, (*s).to_string())).collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(pid, sp)| {
            let client = client.clone();
            let b = brand.clone();
            async move {
                let url = format!("{}/{pid}", b.fsc_base);
                let resp = client
                    .get(&url)
                    .header("Origin", b.origin)
                    .header("Referer", b.referer)
                    .header("Accept", "application/json, text/plain, */*")
                    .header("Accept-Language", "en-US,en;q=0.9")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_cms_page(b.book_name, &val, &sp, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((offs, bs.len()))
            }
        })
        .buffer_unordered(4)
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
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: brand.book_name.to_string(),
            engine: format!("openbet_entain_cms({})", brand.book_name),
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
