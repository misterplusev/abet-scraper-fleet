//! Shared-Oddsmaker Async HTTP/2 Rust Engine: ALTENAR (`altenar_getupcoming_v1`).
//!
//! Proven identical schema across 3 live uncached brands in OC-W11-1 (`PUBLIC_REST_UNCACHED`):
//!   - `winpot` (`integration=winpot.mx`, `countryCode=MX`)
//!   - `nairabet` (`integration=nairabet`, `countryCode=NG`)
//!   - `doradobet` (`integration=doradobet`, `countryCode=PE`)
//! Uses a 3-map join (`competitors`, `markets`, `odds`, `champs`), skips `oddStatus != 0`,
//! and parses `markets[].sv` ONLY for total/handicap market types.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

#[derive(Debug, Clone)]
pub struct AltenarBrand {
    pub book_name: &'static str,
    pub integration: &'static str,
    pub country_code: &'static str,
    pub culture: &'static str,
    pub tz_offset: i32,
}

pub const ALTENAR_VERIFIED_BRANDS: &[AltenarBrand] = &[
    // Baseline 3 OC-W11-1 verified brands
    AltenarBrand { book_name: "winpot", integration: "winpot.mx", country_code: "MX", culture: "en-GB", tz_offset: -360 },
    AltenarBrand { book_name: "nairabet", integration: "nairabet", country_code: "NG", culture: "en-GB", tz_offset: -60 },
    AltenarBrand { book_name: "doradobet", integration: "doradobet", country_code: "PE", culture: "en-GB", tz_offset: 300 },
    // NEW OC-W11-3 verified brands (21/21 HTTP 200 valid JSON with events > 0)
    AltenarBrand { book_name: "team_mexico", integration: "teammexicobets", country_code: "MX", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "golden_palace", integration: "goldenpalace", country_code: "BE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "sportzino", integration: "sportzino", country_code: "US", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "quickbet", integration: "quickbet", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "allbritish_casino", integration: "allbritishcasino", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "pub_casino", integration: "pubcasino", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "lottoland", integration: "ltlint", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "sevenbet", integration: "7bet", country_code: "LT", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "dazn_bet", integration: "daznbet", country_code: "CA", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "starcasino", integration: "starcasino.be", country_code: "BE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "everbet", integration: "everbet", country_code: "BG", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "fastbet", integration: "fastbet", country_code: "IT", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "campobet", integration: "campobet", country_code: "DE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "palms_bet", integration: "palmsbet.com", country_code: "BG", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "jokerbet", integration: "jokerbet", country_code: "MX", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "merkur_xtip", integration: "merkurxtip", country_code: "DE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "arena_plus", integration: "arenaplus", country_code: "PH", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "casinobud", integration: "casinobud", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "strendus", integration: "strendus", country_code: "MX", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "betsul", integration: "betsul", country_code: "BR", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "estrelabet", integration: "estrelabet", country_code: "BR", culture: "en-GB", tz_offset: 0 },
    // NEW OC-W12-4 verified Altenar rows (22 config rows / 21 distinct brands; all probed live HTTP 200 JSON events > 0)
    AltenarBrand { book_name: "playdoit", integration: "playdoit2", country_code: "MX", culture: "es-ES", tz_offset: -360 },
    AltenarBrand { book_name: "hondubet2", integration: "hondubet2", country_code: "HN", culture: "es-ES", tz_offset: -360 },
    AltenarBrand { book_name: "betinia", integration: "betinia", country_code: "SE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "betiniase", integration: "betiniase", country_code: "SE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "wazamba", integration: "wazamba", country_code: "SE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "rabona", integration: "rabona", country_code: "DE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "sokabet", integration: "sokabet", country_code: "TZ", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "masterbets365", integration: "masterbets365", country_code: "NG", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "campeonbet", integration: "campeonbet", country_code: "MX", culture: "es-ES", tz_offset: -360 },
    AltenarBrand { book_name: "magicbet", integration: "magicbet", country_code: "BG", culture: "bg-BG", tz_offset: 120 },
    AltenarBrand { book_name: "micasino", integration: "micasino", country_code: "MX", culture: "es-ES", tz_offset: -360 },
    AltenarBrand { book_name: "mrbit", integration: "mrbit", country_code: "IT", culture: "it-IT", tz_offset: 60 },
    AltenarBrand { book_name: "multibet", integration: "multibet", country_code: "BR", culture: "pt-BR", tz_offset: -180 },
    AltenarBrand { book_name: "paston", integration: "paston", country_code: "ES", culture: "es-ES", tz_offset: 0 },
    AltenarBrand { book_name: "wildz", integration: "wildz", country_code: "SE", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "swiper", integration: "swiper", country_code: "SE", culture: "sv-SE", tz_offset: 0 },
    AltenarBrand { book_name: "topbet", integration: "topbet", country_code: "RO", culture: "ro-RO", tz_offset: 120 },
    AltenarBrand { book_name: "tooniebet", integration: "tooniebet", country_code: "CA", culture: "en-CA", tz_offset: -300 },
    AltenarBrand { book_name: "zulabet", integration: "zulabet", country_code: "RO", culture: "ro-RO", tz_offset: 120 },
    AltenarBrand { book_name: "nomini", integration: "nomini", country_code: "SE", culture: "sv-SE", tz_offset: 0 },
    AltenarBrand { book_name: "akibawin", integration: "akibawin", country_code: "GB", culture: "en-GB", tz_offset: 0 },
    AltenarBrand { book_name: "betplatino", integration: "betplatino", country_code: "PE", culture: "es-ES", tz_offset: 300 },
];

// Core Altenar numeric sportIds (66=Soccer, 67=Basketball, 68=Tennis, 70=Ice Hockey, 75=American Football, 76=Baseball)
const ALTENAR_SPORTS: &[(u32, &str)] = &[
    (66, "soccer"),
    (67, "basketball"),
    (70, "hockey"),
    (75, "football"),
    (68, "tennis"),
    (76, "baseball"),
];

pub fn parse_altenar_upcoming(book: &str, val: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(events) = val.get("events").and_then(|v| v.as_array()) else {
        return Vec::new();
    };

    let mut comp_map: HashMap<i64, String> = HashMap::new();
    if let Some(arr) = val.get("competitors").and_then(|v| v.as_array()) {
        for c in arr {
            if let (Some(id), Some(name)) = (c.get("id").and_then(|v| v.as_i64()), c.get("name").and_then(|v| v.as_str())) {
                comp_map.insert(id, name.trim().to_string());
            }
        }
    }

    let mut champ_map: HashMap<i64, String> = HashMap::new();
    if let Some(arr) = val.get("champs").and_then(|v| v.as_array()) {
        for ch in arr {
            if let (Some(id), Some(name)) = (ch.get("id").and_then(|v| v.as_i64()), ch.get("name").and_then(|v| v.as_str())) {
                champ_map.insert(id, name.trim().to_string());
            }
        }
    }

    let mut mkt_map: HashMap<i64, &Value> = HashMap::new();
    if let Some(arr) = val.get("markets").and_then(|v| v.as_array()) {
        for m in arr {
            if let Some(id) = m.get("id").and_then(|v| v.as_i64()) {
                mkt_map.insert(id, m);
            }
        }
    }

    let mut odd_map: HashMap<i64, &Value> = HashMap::new();
    if let Some(arr) = val.get("odds").and_then(|v| v.as_array()) {
        for o in arr {
            if let Some(id) = o.get("id").and_then(|v| v.as_i64()) {
                odd_map.insert(id, o);
            }
        }
    }

    let sp = norm_sport(default_sport);
    let mut offers = Vec::new();

    for ev in events {
        let ev_id = ev.get("id").and_then(|v| v.as_i64()).map(|x| x.to_string()).unwrap_or_default();
        let ev_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let start_iso = ev.get("startDate").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let league = ev
            .get("champId")
            .and_then(|v| v.as_i64())
            .and_then(|id| champ_map.get(&id).cloned())
            .unwrap_or_else(|| default_sport.to_uppercase());

        let (home, away) = if let Some(cids) = ev.get("competitorIds").and_then(|v| v.as_array()) {
            let h = cids.first().and_then(|v| v.as_i64()).and_then(|id| comp_map.get(&id).cloned()).unwrap_or_default();
            let a = cids.get(1).and_then(|v| v.as_i64()).and_then(|id| comp_map.get(&id).cloned()).unwrap_or_default();
            if !h.is_empty() || !a.is_empty() { (h, a) } else { let (x, y) = split_matchup(&ev_name); (x, y) }
        } else {
            let (x, y) = split_matchup(&ev_name);
            (x, y)
        };
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let Some(mids) = ev.get("marketIds").and_then(|v| v.as_array()) else { continue };
        for mid_v in mids {
            let Some(mid) = mid_v.as_i64() else { continue };
            let Some(mkt) = mkt_map.get(&mid) else { continue };
            let mname = mkt.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let type_id = mkt.get("typeId").and_then(|v| v.as_i64()).unwrap_or(0);

            let (fam, period) = match type_id {
                1 => ("moneyline_3way".to_string(), "full_game".to_string()),
                18 => ("total".to_string(), "full_game".to_string()),
                16 | 14 => ("spread".to_string(), "full_game".to_string()),
                219 => ("moneyline".to_string(), "full_game".to_string()),
                _ => classify_market_family(&mname, &mname),
            };
            let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

            // Only parse `sv` as handicap line on total/spread/handicap market families
            let hcp = if matches!(fam.as_str(), "total" | "alt_total" | "spread" | "alt_spread") {
                mkt.get("sv")
                    .or_else(|| mkt.get("sn"))
                    .and_then(|v| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()))
            } else {
                None
            };

            let rule = if fam == "moneyline_3way" {
                "3way_reg"
            } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                "reg_90m"
            } else {
                "incl_ot"
            }
            .to_string();

            let Some(oids) = mkt.get("oddIds").and_then(|v| v.as_array()) else { continue };
            for oid_v in oids {
                let Some(oid) = oid_v.as_i64() else { continue };
                let Some(odd) = odd_map.get(&oid) else { continue };
                // Exclude any odd with oddStatus != 0 (0 = open observed across all 3 brands)
                if odd.get("oddStatus").and_then(|v| v.as_i64()).unwrap_or(0) != 0 {
                    continue;
                }
                let dec = odd.get("price").and_then(|v| v.as_f64()).unwrap_or(0.0);
                if dec <= 1.0001 {
                    continue;
                }
                let otype = odd.get("typeId").and_then(|v| v.as_i64()).unwrap_or(0);
                let sel_raw = odd.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                let pred_text = match (type_id, otype) {
                    (18, 12) => "Over".to_string(),
                    (18, 13) => "Under".to_string(),
                    (1, 1) | (219, 1) if !home.is_empty() => home.clone(),
                    (1, 3) | (219, 2) if !away.is_empty() => away.clone(),
                    (1, 2) => "Draw".to_string(),
                    _ => sel_raw.clone(),
                };

                let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                    "game".to_string()
                } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                    norm_team(&pred_text)
                } else {
                    let n = norm_text(&pred_text);
                    if n.is_empty() { "game".to_string() } else { n }
                };

                let (pred, eq_mode) = parse_discrete_predicate(stat_name, &pred_text, hcp);

                offers.push(CanonicalOffer {
                    book: book.to_string(),
                    sport: sp.clone(),
                    league: league.clone(),
                    event_id_raw: ev_id.clone(),
                    event_name: ev_name.clone(),
                    away_team: away.clone(),
                    home_team: home.clone(),
                    start_time_utc: start_iso.clone(),
                    is_live: false,
                    market_id_raw: mid.to_string(),
                    raw_market_type: format!("altenar_t{type_id}"),
                    raw_market_name: mname.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject,
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: rule.clone(),
                    selection_id_raw: oid.to_string(),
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

    offers
}

pub async fn scrape_altenar_brand(client: &Client, brand: &AltenarBrand) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(u32, String)> = ALTENAR_SPORTS
        .iter()
        .map(|(id, sp)| (*id, (*sp).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(sid, sp)| {
            let client = client.clone();
            let b = brand.clone();
            async move {
                let url = format!(
                    "https://sb2frontend-altenar2.biahosted.com/api/widget/GetUpcoming?culture={}&timezoneOffset={}&integration={}&deviceType=Desktop&numformat=en&sportId={sid}&countryCode={}",
                    b.culture, b.tz_offset, b.integration, b.country_code
                );
                let resp = client.get(&url).header("Accept", "application/json").send().await?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status().as_u16()).into());
                }
                let bs = resp.bytes().await?;
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_altenar_upcoming(b.book_name, &val, &sp, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((offs, bs.len()))
            }
        })
        .buffer_unordered(3)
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
            Err(e) => {
                errors += 1;
                note_fetch_error(brand.book_name, &*e);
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
            book: brand.book_name.to_string(),
            engine: format!("altenar_shared({})", brand.integration),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if errors == 0 { 100.0 } else { 85.0 },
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
