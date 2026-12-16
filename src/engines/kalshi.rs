//! Book Engine #4 (Pure Rust Async HTTP/2): Kalshi Exchange (Sports + N+ Player Props + KXHIGH* Weather).
//!
//! Maps Kalshi N+ player-prop ladders (e.g. "Keenan Allen: 4+ receptions",
//! "Peyton Watson: 5+ points") directly through Rosetta v2 discrete integer
//! equivalence (`GE:4:no_push`) so they marry live against FanDuel `Over 3.5`!

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, norm_team, norm_text, parse_discrete_predicate,
    CanonicalOffer,
};

const KALSHI_BASE: &str = "https://api.elections.kalshi.com/trade-api/v2";

#[derive(Clone, Copy)]
struct KalshiSeriesSpec {
    series: &'static str,
    sport: &'static str,
    league: &'static str,
    market_family: &'static str,
    stat_name: &'static str,
}

const KALSHI_SERIES: &[KalshiSeriesSpec] = &[
    KalshiSeriesSpec { series: "KXNFLGAME", sport: "football", league: "NFL", market_family: "moneyline", stat_name: "moneyline" },
    KalshiSeriesSpec { series: "KXNBAGAME", sport: "basketball", league: "NBA", market_family: "moneyline", stat_name: "moneyline" },
    KalshiSeriesSpec { series: "KXNHLGAME", sport: "hockey", league: "NHL", market_family: "moneyline", stat_name: "moneyline" },
    KalshiSeriesSpec { series: "KXNFLSPREAD", sport: "football", league: "NFL", market_family: "spread", stat_name: "spread" },
    KalshiSeriesSpec { series: "KXNFLTOTAL", sport: "football", league: "NFL", market_family: "total", stat_name: "total" },
    KalshiSeriesSpec { series: "KXNBASPREAD", sport: "basketball", league: "NBA", market_family: "spread", stat_name: "spread" },
    KalshiSeriesSpec { series: "KXNBATOTAL", sport: "basketball", league: "NBA", market_family: "total", stat_name: "total" },
    KalshiSeriesSpec { series: "KXNFLREC", sport: "football", league: "NFL", market_family: "prop_receptions", stat_name: "receptions" },
    KalshiSeriesSpec { series: "KXNBAPTS", sport: "basketball", league: "NBA", market_family: "prop_points", stat_name: "points" },
    KalshiSeriesSpec { series: "KXNBAREB", sport: "basketball", league: "NBA", market_family: "prop_rebounds", stat_name: "rebounds" },
    KalshiSeriesSpec { series: "KXNBAAST", sport: "basketball", league: "NBA", market_family: "prop_assists", stat_name: "assists" },
    KalshiSeriesSpec { series: "KXNBA3PT", sport: "basketball", league: "NBA", market_family: "prop_threes_made", stat_name: "threes_made" },
    KalshiSeriesSpec { series: "KXHIGHNY", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
    KalshiSeriesSpec { series: "KXHIGHCHI", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
    KalshiSeriesSpec { series: "KXHIGHMIA", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
    KalshiSeriesSpec { series: "KXHIGHAUS", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
    KalshiSeriesSpec { series: "KXHIGHLAX", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
    KalshiSeriesSpec { series: "KXHIGHDEN", sport: "weather", league: "KXHIGH", market_family: "weather_high_temp", stat_name: "temp_f" },
];

fn parse_dollar_prob(m: &Value, dollar_key: &str, cent_key: &str) -> Option<f64> {
    if let Some(s) = m.get(dollar_key).and_then(|v| v.as_str()) {
        if let Ok(p) = s.parse::<f64>() {
            if p > 0.005 && p < 0.995 {
                return Some(p);
            }
        }
    }
    if let Some(c) = m.get(cent_key).and_then(|v| v.as_f64()) {
        let p = c / 100.0;
        if p > 0.005 && p < 0.995 {
            return Some(p);
        }
    }
    None
}

fn parse_kalshi_markets(spec: &KalshiSeriesSpec, markets: &[Value], observed_ms: i64) -> Vec<CanonicalOffer> {
    let mut offers = Vec::with_capacity(markets.len());

    for m in markets {
        let ticker = m.get("ticker").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let ev_ticker = m.get("event_ticker").and_then(|v| v.as_str()).unwrap_or(&ticker).to_string();
        let title = m.get("title").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let subtitle = m.get("yes_sub_title").or_else(|| m.get("subtitle")).and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let start_iso = m
            .get("expected_expiration_time")
            .or_else(|| m.get("close_time"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let Some(p_yes) = parse_dollar_prob(m, "yes_ask_dollars", "yes_ask")
            .or_else(|| parse_dollar_prob(m, "last_price_dollars", "last_price"))
        else {
            continue;
        };
        let dec = 1.0 / p_yes;
        if dec <= 1.0001 {
            continue;
        }

        let liq_usd = m
            .get("liquidity_dollars")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| m.get("open_interest").and_then(|v| v.as_f64()));

        // Subject & predicate extraction
        let (subject, pred, eq_mode) = if spec.market_family.starts_with("prop_") {
            // e.g. "Keenan Allen: 8+ receptions" or "Peyton Watson: 5+ points"
            let (player, rest) = title.split_once(':').unwrap_or((&title, &subtitle));
            let subj = norm_text(player);
            let (p, em) = parse_discrete_predicate(spec.stat_name, rest, None);
            (subj, p, em)
        } else if spec.market_family == "moneyline" {
            let team_raw = title.replace(" wins", "").replace(" Winner?", "").trim().to_string();
            let subj = norm_team(&team_raw);
            let (p, em) = parse_discrete_predicate("moneyline", &team_raw, None);
            (subj, p, em)
        } else {
            let subj = norm_text(if !subtitle.is_empty() { &subtitle } else { &title });
            (subj, format!("SEL:{}", norm_text(&ticker)), "exact".to_string())
        };

        let ev_key = if spec.sport == "weather" {
            format!("weather:{}:{ev_ticker}", &start_iso[..start_iso.len().min(10)])
        } else {
            canonical_event_key(spec.sport, &ev_ticker, "", &start_iso)
        };

        offers.push(CanonicalOffer {
            book: "kalshi".to_string(),
            sport: spec.sport.to_string(),
            league: spec.league.to_string(),
            event_id_raw: ev_ticker.clone(),
            event_name: if !title.is_empty() { title.clone() } else { ev_ticker },
            away_team: String::new(),
            home_team: String::new(),
            start_time_utc: start_iso,
            is_live: false,
            market_id_raw: ticker.clone(),
            raw_market_type: spec.series.to_string(),
            raw_market_name: title,
            canonical_event_key: ev_key,
            canonical_market_family: spec.market_family.to_string(),
            period: "full_game".to_string(),
            subject,
            canonical_predicate: pred,
            equiv_mode: eq_mode,
            settlement_rule: "50_50_split_or_exchange".to_string(),
            selection_id_raw: format!("{}:yes", ticker),
            selection_raw: if !subtitle.is_empty() { subtitle } else { ticker },
            handicap: None,
            price_decimal: (dec * 10000.0).round() / 10000.0,
            price_american: decimal_to_american(dec),
            limit_usd: liq_usd.map(|x| (x * 100.0).round() / 100.0),
            observed_at_ms: observed_ms,
        });
    }
    offers
}

pub async fn scrape_kalshi(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let results: Vec<_> = stream::iter(KALSHI_SERIES.to_vec())
        .map(|spec| {
            let client = client.clone();
            async move {
                let url = format!("{KALSHI_BASE}/markets?series_ticker={}&status=open&limit=200", spec.series);
                let resp = client.get(&url).send().await?;
                let bs = resp.bytes().await?;
                let len = bs.len();
                let val: Value = serde_json::from_slice(&bs)?;
                let mkts = val.get("markets").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                let offs = parse_kalshi_markets(&spec, &mkts, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((spec.sport, offs, len))
            }
        })
        .buffer_unordered(6)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut active_sports: HashSet<&str> = HashSet::new();

    for r in results {
        match r {
            Ok((sp, offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(o.market_id_raw.clone(), o);
                }
            }
            Err(_) => errors += 1,
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let prop_offers = offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count();
    let discrete_equiv_offers = offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "kalshi".to_string(),
            engine: "kalshi_clob_v2".to_string(),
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
            prop_offers,
            discrete_equiv_offers,
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
