//! Budget-Safe Shared Proxy Cache for Sanctioned US Regulated Books (Pure Rust `reqwest + rustls`).
//!
//! Why this shared cache exists:
//!   TheOddsAPI v4 charges `ceil(bookmakers_count / 10)` credits per market. Querying all 4 WAF-blocked
//!   US regulated books (`draftkings,betmgm,hardrockbet,espnbet`) in ONE batched request costs exactly
//!   3 credits per sport (15 credits per 5-sport sweep = 135 credits/day at 2.5h cadence, strictly inside
//!   our $0.00/mo 9-key 4,500-credit/month free ceiling), while each book has its own clearly named
//!   per-book `.rs` module (`draftkings.rs`, `betmgm.rs`, `hardrock.rs`, `espnbet.rs`), independent
//!   actor loop, and independent Hub WAL-ACK publisher.
//!
//! Uses Pure-Rust `reqwest + rustls` (zero OpenSSL 3 `UNEXPECTED_EOF_WHILE_READING` errors on HF Docker).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use chrono::{DateTime, Utc};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, decimal_to_american, norm_sport, norm_team, parse_discrete_predicate,
    CanonicalOffer,
};

const DEFAULT_PROXY_BASE: &str = "https://abet-theoddsapi-proxy.abetco.workers.dev";
const BOOKMAKERS_CSV: &str = "draftkings,betmgm,hardrockbet,espnbet";
const MAX_DAILY_CREDITS: u32 = 135;
const DEFAULT_SWEEP_INTERVAL_S: u64 = 9_000; // 2.5h -> ~9 sweeps/day <= 135 credits/day
const ZERO_CREDIT_RETRY_S: u64 = 60;

const US_SPORTS: &[(&str, &str, &str)] = &[
    ("americanfootball_nfl", "football", "NFL"),
    ("basketball_nba", "basketball", "NBA"),
    ("icehockey_nhl", "hockey", "NHL"),
    ("americanfootball_ncaaf", "football", "CFB"),
    ("basketball_ncaab", "basketball", "NCAAB"),
];

#[derive(Default)]
struct SharedSweepState {
    last_sweep_at: Option<Instant>,
    last_sweep_ok: bool,
    credits_day: String,
    credits_today: u32,
    by_book: HashMap<String, Vec<CanonicalOffer>>,
    last_errors: usize,
    last_raw_bytes: usize,
    last_http_reqs: usize,
}

static SHARED_STATE: OnceLock<Arc<Mutex<SharedSweepState>>> = OnceLock::new();

fn state_handle() -> Arc<Mutex<SharedSweepState>> {
    SHARED_STATE
        .get_or_init(|| Arc::new(Mutex::new(SharedSweepState::default())))
        .clone()
}

fn clean_id(raw: &str) -> String {
    let s: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = s.trim_matches('_');
    if trimmed.is_empty() {
        "x".to_string()
    } else {
        trimmed.chars().take(96).collect()
    }
}

pub fn parse_oddsapi_sport_for_book(
    events: &[Value],
    api_book_key: &str,
    canon_book_slug: &str,
    sport_raw: &str,
    league: &str,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    let sp = norm_sport(sport_raw);
    let mut offers = Vec::new();
    let mut seen: HashSet<(String, String, String)> = HashSet::new();

    for ev in events {
        let ev_id = clean_id(ev.get("id").and_then(|v| v.as_str()).unwrap_or(""));
        let away = ev.get("away_team").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let home = ev.get("home_team").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let start_iso = ev
            .get("commence_time")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if ev_id == "x" || away.is_empty() || home.is_empty() || start_iso.is_empty() {
            continue;
        }
        let is_live = DateTime::parse_from_rfc3339(&start_iso)
            .map(|dt| dt.timestamp_millis() <= observed_ms)
            .unwrap_or(false);
        let ev_name = format!("{away} @ {home}");
        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);

        let Some(bookmakers) = ev.get("bookmakers").and_then(|v| v.as_array()) else {
            continue;
        };
        for bk in bookmakers {
            let k = bk.get("key").and_then(|v| v.as_str()).unwrap_or("").trim();
            if !k.eq_ignore_ascii_case(api_book_key) {
                continue;
            }
            let Some(markets) = bk.get("markets").and_then(|v| v.as_array()) else {
                continue;
            };
            for mkt in markets {
                let mkey = mkt.get("key").and_then(|v| v.as_str()).unwrap_or("").trim();
                let (fam, raw_mtype, raw_mname) = match mkey {
                    "h2h" => ("moneyline", "MONEYLINE", "Moneyline"),
                    "spreads" => ("spread", "SPREAD", "Spread"),
                    "totals" => ("total", "TOTAL", "Total"),
                    _ => continue,
                };
                let mkt_id = clean_id(&format!("{ev_id}_{mkey}"));
                let Some(outcomes) = mkt.get("outcomes").and_then(|v| v.as_array()) else {
                    continue;
                };
                for out in outcomes {
                    let sel_raw = out.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let Some(dec) = out.get("price").and_then(|v| v.as_f64()) else {
                        continue;
                    };
                    if sel_raw.is_empty() || !dec.is_finite() || dec <= 1.0001 {
                        continue;
                    }
                    let Some(amer) = decimal_to_american(dec) else {
                        continue;
                    };
                    if amer.unsigned_abs() < 100 {
                        continue;
                    }

                    let hcp = if matches!(mkey, "spreads" | "totals") {
                        let Some(pt) = out.get("point").and_then(|v| v.as_f64()) else {
                            continue;
                        };
                        if !pt.is_finite() {
                            continue;
                        }
                        Some(if mkey == "totals" { pt.abs() } else { pt })
                    } else {
                        None
                    };

                    let (sel_clean, sel_id) = match mkey {
                        "totals" => {
                            let is_over = sel_raw.to_ascii_lowercase().starts_with("over");
                            let slug = if is_over { "over" } else { "under" };
                            let label = if is_over { "Over" } else { "Under" };
                            (
                                label.to_string(),
                                clean_id(&format!("{mkt_id}_{slug}_{:.1}", hcp.unwrap_or(0.0))),
                            )
                        }
                        "spreads" => {
                            let slug = if sel_raw == away {
                                "away".to_string()
                            } else if sel_raw == home {
                                "home".to_string()
                            } else {
                                clean_id(sel_raw)
                            };
                            let pt_slug = format!("{:.1}", hcp.unwrap_or(0.0))
                                .replace('+', "p")
                                .replace('-', "m");
                            (sel_raw.to_string(), clean_id(&format!("{mkt_id}_{slug}_{pt_slug}")))
                        }
                        _ => {
                            let slug = if sel_raw == away {
                                "away".to_string()
                            } else if sel_raw == home {
                                "home".to_string()
                            } else {
                                clean_id(sel_raw)
                            };
                            (sel_raw.to_string(), clean_id(&format!("{mkt_id}_{slug}")))
                        }
                    };

                    let triple = (ev_id.clone(), mkt_id.clone(), sel_id.clone());
                    if !seen.insert(triple) {
                        continue;
                    }

                    let subject = if fam == "total" {
                        "game".to_string()
                    } else {
                        norm_team(&sel_clean)
                    };
                    let (pred, eq_mode) = parse_discrete_predicate(fam, &sel_clean, hcp);

                    offers.push(CanonicalOffer {
                        book: canon_book_slug.to_string(),
                        sport: sp.clone(),
                        league: league.to_string(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live,
                        market_id_raw: mkt_id.clone(),
                        raw_market_type: raw_mtype.to_string(),
                        raw_market_name: raw_mname.to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: fam.to_string(),
                        period: "full_game".to_string(),
                        subject,
                        canonical_predicate: pred,
                        equiv_mode: eq_mode,
                        settlement_rule: "incl_ot".to_string(),
                        selection_raw: sel_clean,
                        selection_id_raw: sel_id,
                        handicap: hcp,
                        price_decimal: (dec * 10_000.0).round() / 10_000.0,
                        price_american: Some(amer),
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }
        }
    }

    offers
}

async fn ensure_fresh_batched_sweep(client: &Client) {
    let lock = state_handle();
    let mut guard = lock.lock().await;

    let interval_s = std::env::var("US_BOOKS_POLL_INTERVAL_S")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_SWEEP_INTERVAL_S);
    let max_daily = std::env::var("US_BOOKS_MAX_DAILY_CREDITS")
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(MAX_DAILY_CREDITS);

    let ttl = if guard.last_sweep_ok {
        interval_s
    } else {
        ZERO_CREDIT_RETRY_S
    };
    if let Some(prev) = guard.last_sweep_at {
        if prev.elapsed().as_secs() < ttl {
            return;
        }
    }

    let today = Utc::now().format("%Y-%m-%d").to_string();
    if guard.credits_day != today {
        guard.credits_day = today;
        guard.credits_today = 0;
    }
    let sweep_cost = (US_SPORTS.len() as u32) * 3;
    if guard.credits_today + sweep_cost > max_daily {
        guard.last_sweep_at = Some(Instant::now());
        guard.last_sweep_ok = true;
        return;
    }

    let proxy_base = std::env::var("ABET_ODDSAPI_PROXY_URL")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_PROXY_BASE.to_string());

    let observed_ms = Utc::now().timestamp_millis();
    let mut next_by_book: HashMap<String, Vec<CanonicalOffer>> = HashMap::new();
    for slug in ["draftkings", "betmgm", "hardrock", "espnbet"] {
        next_by_book.insert(slug.to_string(), Vec::new());
    }

    let mut errors = 0usize;
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut credits_spent = 0u32;

    for (sport_key, sport_raw, league) in US_SPORTS {
        let url = format!(
            "{proxy_base}/odds/{sport_key}?bookmakers={BOOKMAKERS_CSV}&markets=h2h,spreads,totals&oddsFormat=decimal"
        );
        let mut resp_bytes: Option<Vec<u8>> = None;
        for attempt in 0..2 {
            match client
                .get(&url)
                .header("Accept", "application/json")
                .header("User-Agent", "abet-rust-us-regulated/1.0")
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => {
                    if let Ok(bs) = r.bytes().await {
                        resp_bytes = Some(bs.to_vec());
                        break;
                    }
                }
                _ => {
                    if attempt == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                    }
                }
            }
        }
        let Some(bs) = resp_bytes else {
            errors += 1;
            continue;
        };
        http_reqs += 1;
        raw_bytes += bs.len();
        credits_spent += 3;

        let Ok(events) = serde_json::from_slice::<Vec<Value>>(&bs) else {
            errors += 1;
            continue;
        };
        for (api_key, slug) in [
            ("draftkings", "draftkings"),
            ("betmgm", "betmgm"),
            ("hardrockbet", "hardrock"),
            ("espnbet", "espnbet"),
        ] {
            let parsed = parse_oddsapi_sport_for_book(&events, api_key, slug, sport_raw, league, observed_ms);
            next_by_book.entry(slug.to_string()).or_default().extend(parsed);
        }
    }

    guard.credits_today += credits_spent;
    guard.last_sweep_at = Some(Instant::now());
    guard.last_errors = errors;
    guard.last_raw_bytes = raw_bytes;
    guard.last_http_reqs = http_reqs;
    guard.last_sweep_ok = credits_spent > 0;
    if credits_spent > 0 {
        guard.by_book = next_by_book;
    }
    let dk_n = guard.by_book.get("draftkings").map(|v| v.len()).unwrap_or(0);
    let mgm_n = guard.by_book.get("betmgm").map(|v| v.len()).unwrap_or(0);
    let hr_n = guard.by_book.get("hardrock").map(|v| v.len()).unwrap_or(0);
    let espn_n = guard.by_book.get("espnbet").map(|v| v.len()).unwrap_or(0);
    println!(
        "[abet-us-regulated-rust] sweep done: dk={dk_n} betmgm={mgm_n} hardrock={hr_n} espnbet={espn_n} credits_today={}/{max_daily} errors={errors}",
        guard.credits_today
    );
}

pub async fn scrape_us_regulated_book(
    client: &Client,
    canon_book_slug: &str,
    engine_label: &str,
) -> BookCycleResult {
    let t0 = Instant::now();
    ensure_fresh_batched_sweep(client).await;

    let (offers, errors, raw_bytes, http_reqs) = {
        let guard = state_handle();
        let st = guard.lock().await;
        (
            st.by_book.get(canon_book_slug).cloned().unwrap_or_default(),
            st.last_errors,
            st.last_raw_bytes / 4,
            st.last_http_reqs,
        )
    };

    let sports: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: canon_book_slug.to_string(),
            engine: engine_label.to_string(),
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
