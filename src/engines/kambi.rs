//! Shared-Oddsmaker Async HTTP/2 Rust Engine: KAMBI (1 Module -> BetRivers, Unibet, BetParx, Paf, etc.!).
//!
//! Includes OC-W6-3 Masked-HTTP-200 Geo-Block Guard: rejects Kambi responses whose
//! body contains "403 - Not Available" or HTML instead of JSON BEFORE decoding.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, CanonicalOffer,
};

#[derive(Debug, Clone)]
pub struct KambiSkin {
    pub book_name: &'static str,
    pub skin_code: &'static str,
    pub market: &'static str,
    pub lang: &'static str,
    pub host: &'static str,
}

const KAMBI_EU: &str = "eu-offering-api.kambicdn.com";
const KAMBI_OC: &str = "oc-offering-api.kambicdn.com";
const KAMBI_US: &str = "us.offering-api.kambicdn.com";

pub const KAMBI_VERIFIED_SKINS: &[KambiSkin] = &[
    // US Regulated Kambi Skins (16)
    KambiSkin { book_name: "betrivers_pa", skin_code: "rsiuspa", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_nj", skin_code: "rsiusnj", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_ny", skin_code: "rsiusny", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_il", skin_code: "rsiusil", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_mi", skin_code: "rsiusmi", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_co", skin_code: "rsiusco", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_va", skin_code: "rsiusva", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_in", skin_code: "rsiusin", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_ia", skin_code: "rsiusia", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_oh", skin_code: "rsiusoh", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_wv", skin_code: "rsiuswv", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_az", skin_code: "rsiusaz", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betrivers_md", skin_code: "rsiusmd", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betparx_pa", skin_code: "parxuspa", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "betparx_md", skin_code: "parxusmd", market: "US", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "ballybet", skin_code: "bcsusaz", market: "US", lang: "en_US", host: KAMBI_EU },
    // Canada / LatAm / Australia Multi-Host Kambi Skins (5)
    KambiSkin { book_name: "betrivers_on", skin_code: "rsicaon", market: "CA", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_on", skin_code: "leocaon", market: "CA-ON", lang: "en_CA", host: KAMBI_EU },
    KambiSkin { book_name: "tabtouch", skin_code: "rwwawa", market: "AU", lang: "en_AU", host: KAMBI_OC },
    KambiSkin { book_name: "unibet_au", skin_code: "ubau", market: "AU", lang: "en_AU", host: KAMBI_OC },
    KambiSkin { book_name: "rushbet", skin_code: "rsico", market: "CO", lang: "es_CO", host: KAMBI_US },
    // UK / EU / Nordic Kambi Skins (14)
    KambiSkin { book_name: "betuk", skin_code: "betuk", market: "GB", lang: "en_GB", host: KAMBI_EU },
    KambiSkin { book_name: "grosvenor", skin_code: "gruk", market: "GB", lang: "en_GB", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_gb", skin_code: "leoal", market: "GB", lang: "en_GB", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_nl", skin_code: "leonl", market: "NL", lang: "nl_NL", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_es", skin_code: "leoes", market: "ES", lang: "es_ES", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_it", skin_code: "leoit", market: "IT", lang: "it_IT", host: KAMBI_EU },
    KambiSkin { book_name: "leovegas_ie", skin_code: "leoie", market: "IE", lang: "en_IE", host: KAMBI_EU },
    KambiSkin { book_name: "atg", skin_code: "atg", market: "SE", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "svenskaspel", skin_code: "svenskaspel", market: "SE", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "pmu", skin_code: "pmusportsfr", market: "FR", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "unibet_uk", skin_code: "ubuk", market: "GB", lang: "en_GB", host: KAMBI_EU },
    KambiSkin { book_name: "unibet_se", skin_code: "ubse", market: "SE", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "unibet_dk", skin_code: "ubdk", market: "DK", lang: "en_US", host: KAMBI_EU },
    KambiSkin { book_name: "paf", skin_code: "paf", market: "ZZ", lang: "en_US", host: KAMBI_EU },
    // NEW OC-W12-4 verified Kambi skin (HTTP 200 JSON)
    KambiSkin { book_name: "coolbet", skin_code: "coolbet", market: "EE", lang: "en_US", host: KAMBI_EU },
];

fn is_masked_kambi_403(bytes: &[u8]) -> bool {
    let head = std::str::from_utf8(&bytes[..bytes.len().min(512)]).unwrap_or("");
    let low = head.to_ascii_lowercase();
    low.contains("403 - not available") || low.contains("<html") || low.contains("access denied")
}

/// Polite Kambi GET with automatic HTTP 429 exponential backoff so shared EU/US Kambi hosts
/// never suffer zero-offer cycles on BetRivers or Bally Bet.
async fn kambi_get_bytes(client: &Client, url: &str) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let mut backoff_ms = 1200u64;
    for attempt in 0..3u8 {
        let resp = client.get(url).send().await?;
        let status = resp.status();
        if status.as_u16() == 429 && attempt < 2 {
            let wait = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .map(|secs| (secs.min(8)) * 1000)
                .unwrap_or(backoff_ms);
            tokio::time::sleep(Duration::from_millis(wait)).await;
            backoff_ms = (backoff_ms * 2).min(5000);
            continue;
        }
        if !status.is_success() {
            return Err(format!("HTTP {}", status.as_u16()).into());
        }
        return Ok(resp.bytes().await?.to_vec());
    }
    Err("HTTP 429 after retries".into())
}

pub fn parse_kambi_betoffers_for_event(
    book: &str,
    ev: &Value,
    bet_offers: &[Value],
    default_sport: &str,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    let mut offers = Vec::new();
    let ev_id = json_id_str(ev.get("id"));
    let ev_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let home = ev.get("homeName").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let away = ev.get("awayName").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let start_iso = ev.get("start").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let is_live = ev.get("state").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("STARTED");
    let league = ev.get("group").and_then(|v| v.as_str()).unwrap_or(default_sport).to_string();
    let sport_raw = ev.get("sport").and_then(|v| v.as_str()).unwrap_or(default_sport);
    let sp = norm_sport(sport_raw);
    let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

    for bo in bet_offers {
        let mid = json_id_str(bo.get("id"));
        let raw_mtype = bo
            .pointer("/betOfferType/englishName")
            .or_else(|| bo.pointer("/betOfferType/name"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let raw_mname = bo
            .pointer("/criterion/englishLabel")
            .or_else(|| bo.pointer("/criterion/label"))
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
        }
        .to_string();

        let Some(outcomes) = bo.get("outcomes").and_then(|v| v.as_array()) else {
            continue;
        };

        for out in outcomes {
            if !out.get("status").and_then(|v| v.as_str()).unwrap_or("OPEN").eq_ignore_ascii_case("OPEN") {
                continue;
            }
            let odds_milli = out.get("odds").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let dec = odds_milli / 1000.0;
            if dec <= 1.0001 {
                continue;
            }
            let mut hcp = out.get("line").and_then(|v| v.as_f64()).map(|x| x / 1000.0);
            if hcp == Some(0.0) && matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "btts") {
                hcp = None;
            }

            let sel_raw = out
                .get("participant")
                .or_else(|| out.get("englishLabel"))
                .or_else(|| out.get("label"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();

            let label_low = out.get("englishLabel").or_else(|| out.get("label")).and_then(|v| v.as_str()).unwrap_or("");
            let pred_text = if label_low.eq_ignore_ascii_case("Over") || label_low.eq_ignore_ascii_case("Under") {
                label_low.to_string()
            } else {
                sel_raw.clone()
            };

            let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                "game".to_string()
            } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                norm_team(&sel_raw)
            } else {
                let n = norm_text(&sel_raw);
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
                is_live,
                market_id_raw: mid.clone(),
                raw_market_type: raw_mtype.clone(),
                raw_market_name: raw_mname.clone(),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: fam.clone(),
                period: period.clone(),
                subject,
                canonical_predicate: pred,
                equiv_mode: eq_mode,
                settlement_rule: rule.clone(),
                selection_id_raw: json_id_str(out.get("id")),
                selection_raw: sel_raw,
                handicap: hcp,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: decimal_to_american(dec),
                limit_usd: None,
                observed_at_ms: observed_ms,
            });
        }
    }
    offers
}

fn parse_kambi_list_view(book: &str, val: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let Some(events) = val.get("events").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut offers = Vec::new();
    for item in events {
        let Some(ev) = item.get("event") else { continue };
        let Some(bet_offers) = item.get("betOffers").and_then(|v| v.as_array()) else {
            continue;
        };
        offers.extend(parse_kambi_betoffers_for_event(book, ev, bet_offers, default_sport, observed_ms));
    }
    offers
}

const KAMBI_FUTURES_SPORTS: &[(&str, &str)] = &[
    ("american_football", "American Football"),
    ("basketball", "Basketball"),
    ("ice_hockey", "Ice Hockey"),
    ("baseball", "Baseball"),
];

pub async fn scrape_kambi_skin(client: &Client, skin: &KambiSkin, max_deep_events: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let base = format!("https://{}/offering/v2018/{}", skin.host, skin.skin_code);

    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut masked_geo = false;
    let mut sport_slugs: Vec<(String, String)> = Vec::new();

    let grp_url = format!("{base}/group.json?lang={}&market={}", skin.lang, skin.market);
    match kambi_get_bytes(client, &grp_url).await {
        Ok(bs) => {
            http_reqs += 1;
            raw_bytes += bs.len();
            if is_masked_kambi_403(&bs) {
                masked_geo = true;
            } else if let Ok(val) = serde_json::from_slice::<Value>(&bs) {
                if let Some(groups) = val.pointer("/group/groups").and_then(|v| v.as_array()) {
                    for g in groups {
                        let term = g.get("termKey").and_then(|v| v.as_str()).unwrap_or("");
                        let name = g.get("englishName").or_else(|| g.get("name")).and_then(|v| v.as_str()).unwrap_or(term);
                        let ev_cnt = g.get("eventCount").and_then(|v| v.as_u64()).unwrap_or(0);
                        if !term.is_empty() && ev_cnt > 0 {
                            sport_slugs.push((term.to_string(), name.to_string()));
                        }
                    }
                }
            }
        }
        Err(_) => {
            errors += 1;
        }
    }

    let results: Vec<_> = stream::iter(sport_slugs)
        .map(|(term, name)| {
            let client = client.clone();
            let base = base.clone();
            let book = skin.book_name;
            let market = skin.market;
            let lang = skin.lang;
            async move {
                tokio::time::sleep(Duration::from_millis(80)).await;
                let url = format!("{base}/listView/{term}/all/all/all/matches.json?lang={lang}&market={market}&useCombined=true&useCombinedLive=true");
                let bs = kambi_get_bytes(&client, &url).await?;
                if is_masked_kambi_403(&bs) {
                    return Ok::<_, Box<dyn std::error::Error + Send + Sync>>((Vec::new(), bs.len(), true));
                }
                let val: Value = serde_json::from_slice(&bs)?;
                let offs = parse_kambi_list_view(book, &val, &name, observed_ms);
                Ok((offs, bs.len(), false))
            }
        })
        .buffer_unordered(2)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut active_sports: HashSet<String> = HashSet::new();
    for r in results {
        match r {
            Ok((offs, rb, geo)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if geo {
                    masked_geo = true;
                }
                for o in offs {
                    active_sports.insert(o.sport.clone());
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let tier0_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    // Tier-1 Deep Props / Team Props / Alt Lines (/betoffer/event/{id}.json — up to 766 betOffers/game!)
    // + Futures / Outrights (/listView/{sport}/all/all/all/competitions.json) on flagged skins!
    if max_deep_events > 0 && !masked_geo {
        // 1. Futures & Outrights for US major sports
        let fut_targets: Vec<(String, String)> = KAMBI_FUTURES_SPORTS
            .iter()
            .map(|(t, n)| ((*t).to_string(), (*n).to_string()))
            .collect();
        let fut_res: Vec<_> = stream::iter(fut_targets)
            .map(|(term, name)| {
                let client = client.clone();
                let base = base.clone();
                let book = skin.book_name;
                let market = skin.market;
                let lang = skin.lang;
                async move {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    let url = format!("{base}/listView/{term}/all/all/all/competitions.json?lang={lang}&market={market}");
                    let bs = kambi_get_bytes(&client, &url).await?;
                    if is_masked_kambi_403(&bs) {
                        return Ok::<_, Box<dyn std::error::Error + Send + Sync>>((Vec::new(), bs.len()));
                    }
                    let val: Value = serde_json::from_slice(&bs)?;
                    let offs = parse_kambi_list_view(book, &val, &name, observed_ms);
                    Ok((offs, bs.len()))
                }
            })
            .buffer_unordered(2)
            .collect()
            .await;

        for r in fut_res {
            if let Ok((offs, rb)) = r {
                http_reqs += 1;
                raw_bytes += rb;
                for o in offs {
                    active_sports.insert(o.sport.clone());
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
            }
        }

        // 2. Deep event props / team props / alt lines for top NFL/NBA/NHL matchups
        let mut prio_events: Vec<(u8, String, String)> = Vec::new();
        let mut seen_eids: HashSet<String> = HashSet::new();
        for o in all_offers.values() {
            if !o.event_id_raw.is_empty() && seen_eids.insert(o.event_id_raw.clone()) {
                let lg = o.league.to_ascii_uppercase();
                let prio = if lg.contains("NFL") || lg.contains("NBA") {
                    0
                } else if lg.contains("NHL") || lg.contains("NCAAB") || lg.contains("NCAAF") {
                    1
                } else {
                    2
                };
                if prio <= 1 {
                    prio_events.push((prio, o.event_id_raw.clone(), o.sport.clone()));
                }
            }
        }
        prio_events.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let deep_ids: Vec<(String, String)> = prio_events
            .into_iter()
            .take(max_deep_events)
            .map(|(_, id, sp)| (id, sp))
            .collect();

        let deep_res: Vec<_> = stream::iter(deep_ids)
            .map(|(eid, sp)| {
                let client = client.clone();
                let base = base.clone();
                let book = skin.book_name;
                let market = skin.market;
                let lang = skin.lang;
                async move {
                    tokio::time::sleep(Duration::from_millis(90)).await;
                    let url = format!("{base}/betoffer/event/{eid}.json?lang={lang}&market={market}&includeParticipants=true");
                    let bs = kambi_get_bytes(&client, &url).await?;
                    if is_masked_kambi_403(&bs) {
                        return Ok::<_, Box<dyn std::error::Error + Send + Sync>>((Vec::new(), bs.len()));
                    }
                    let val: Value = serde_json::from_slice(&bs)?;
                    let Some(ev) = val.get("events").and_then(|v| v.as_array()).and_then(|a| a.first()) else {
                        return Ok((Vec::new(), bs.len()));
                    };
                    let Some(bos) = val.get("betOffers").and_then(|v| v.as_array()) else {
                        return Ok((Vec::new(), bs.len()));
                    };
                    let offs = parse_kambi_betoffers_for_event(book, ev, bos, &sp, observed_ms);
                    Ok((offs, bs.len()))
                }
            })
            .buffer_unordered(2)
            .collect()
            .await;

        for r in deep_res {
            if let Ok((offs, rb)) = r {
                http_reqs += 1;
                raw_bytes += rb;
                for o in offs {
                    active_sports.insert(o.sport.clone());
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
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
            book: skin.book_name.to_string(),
            engine: format!("kambi_shared({})", skin.skin_code),
            cycle_ms,
            tier0_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if masked_geo { 0.0 } else { 100.0 },
            total_offers: offers.len(),
            prop_offers: offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count(),
            discrete_equiv_offers: offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count(),
            offers_with_limit_usd: 0,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: masked_geo,
        },
        offers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kambi_masked_200_403_body_is_detected() {
        assert!(is_masked_kambi_403(b"<html><body><h1>403 - Not Available</h1></body></html>"));
        assert!(!is_masked_kambi_403(br#"{"events":[],"group":{"groups":[]}}"#));
    }

    #[test]
    fn test_kambi_malformed_market_ids_never_trigger_false_withdrawal() {
        use crate::hub_push::HubVenuePublisher;

        let ev = serde_json::json!({
            "id": 1000,
            "name": "POR @ DEN",
            "awayName": "POR",
            "homeName": "DEN",
            "start": "2026-12-16T20:00:00Z",
            "group": "NBA",
            "sport": "BASKETBALL"
        });
        let mk_bos = |id2: Value| {
            vec![
                serde_json::json!({
                    "id": 2000,
                    "betOfferType": { "englishName": "Over/Under" },
                    "criterion": { "englishLabel": "Total Points" },
                    "outcomes": [{ "id": 800, "englishLabel": "Over", "line": 213500, "odds": 1910, "status": "OPEN" }]
                }),
                serde_json::json!({
                    "id": id2,
                    "betOfferType": { "englishName": "Over/Under" },
                    "criterion": { "englishLabel": "Total Points" },
                    "outcomes": [{ "id": 801, "englishLabel": "Under", "line": 213500, "odds": 1910, "status": "OPEN" }]
                }),
            ]
        };
        let mut pub_k = HubVenuePublisher::default();
        let base = parse_kambi_betoffers_for_event("betrivers_pa", &ev, &mk_bos(serde_json::json!(2001)), "basketball", 1797385781000);
        assert_eq!(base.len(), 2);
        assert_eq!(base[1].market_id_raw, "2001");
        let b1 = pub_k.prepare_batch("betrivers_pa", &base, true).unwrap();
        pub_k.commit_ack(b1);

        // Equivalent JSON string "2001" -> identical "2001" -> no-op!
        let str_same = parse_kambi_betoffers_for_event("betrivers_pa", &ev, &mk_bos(serde_json::json!("2001")), "basketball", 1797385782000);
        assert_eq!(str_same[1].market_id_raw, "2001");
        assert!(pub_k.prepare_batch("betrivers_pa", &str_same, true).is_none());

        // Malformed null / bool / object -> empty market_id_raw -> 0 upserts, 0 false withdrawals!
        for bad in [Value::Null, serde_json::json!(true), serde_json::json!({})] {
            let sweep = parse_kambi_betoffers_for_event("betrivers_pa", &ev, &mk_bos(bad), "basketball", 1797385783000);
            assert_eq!(sweep[1].market_id_raw, "");
            assert!(pub_k.prepare_batch("betrivers_pa", &sweep, true).is_none());
        }
    }
}
