//! Book #115 Direct Native Rust Engine: DraftKings (`dkusaz` sportscontent v1).
//!
//! Transport: `wreq 0.15.3` + BoringSSL with `Emulation::Chrome137` (TLS/JA3/JA4 + HTTP/2
//! fingerprint), the same transport that passed the exhaustive DraftKings Rust proof on
//! GitHub Actions (`50150855810`) and HF Space #3 (`17e1815`). Plain reQwest/rustls
//! HTTP/2 is rejected with HTTP 403 by DraftKings' Akamai edge from every cloud runtime.
//!
//! Dual-lane architecture (mirrors the proven FanDuel fleet pattern):
//!   1. `scrape_draftkings_board` - Tier-0 fast lane: all 20 DKUS AZ league roots
//!      (~20 requests, 8-way concurrency) -> live Moneyline / Spread / Total /
//!      Puck Line / Run Line / Total Goals / 3-way Moneyline board offers.
//!   2. `scrape_draftkings_deep` - Deep lane: picks the top live/upcoming events and
//!      crawls `/events/{id}/categories` plus every event-scoped league subcategory tab
//!      (player props, milestones, game props, team totals, alternate lines).
//!
//! Native DraftKings IDs are preserved verbatim (`market_id_raw`, `selection_id_raw`,
//! `event_id_raw`); zero syntax/rounding drops; suspended selections are skipped.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;
use wreq_util::Emulation;

use crate::engines::{BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, norm_sport, norm_team,
    norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const DK_BASE: &str = "https://sportsbook-nash.draftkings.com/api/sportscontent/dkusaz/v1";
const DK_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36";
const DK_ORIGIN: &str = "https://sportsbook.draftkings.com";
const DK_REFERER: &str = "https://sportsbook.draftkings.com/";

struct DkLeague {
    id: &'static str,
    sport: &'static str,
    league: &'static str,
}

/// The 20 DKUS AZ leagues used by the dashboard relay, ordered by priority for the deep lane.
const DK_LEAGUES: &[DkLeague] = &[
    DkLeague { id: "88808", sport: "football", league: "NFL" },
    DkLeague { id: "42648", sport: "basketball", league: "NBA" },
    DkLeague { id: "42133", sport: "hockey", league: "NHL" },
    DkLeague { id: "84240", sport: "baseball", league: "MLB" },
    DkLeague { id: "87637", sport: "football", league: "CFB" },
    DkLeague { id: "92483", sport: "basketball", league: "CBB" },
    DkLeague { id: "36647", sport: "basketball", league: "NCAAW" },
    DkLeague { id: "40253", sport: "soccer", league: "EPL" },
    DkLeague { id: "40685", sport: "soccer", league: "UCL" },
    DkLeague { id: "41410", sport: "soccer", league: "UEL" },
    DkLeague { id: "40031", sport: "soccer", league: "LA LIGA" },
    DkLeague { id: "40030", sport: "soccer", league: "SERIE A" },
    DkLeague { id: "40481", sport: "soccer", league: "BUNDESLIGA" },
    DkLeague { id: "40032", sport: "soccer", league: "LIGUE 1" },
    DkLeague { id: "89345", sport: "soccer", league: "MLS" },
    DkLeague { id: "40817", sport: "soccer", league: "EFL" },
    DkLeague { id: "56687", sport: "soccer", league: "FA CUP" },
    DkLeague { id: "94682", sport: "basketball", league: "WNBA" },
    DkLeague { id: "9034", sport: "mma", league: "MMA" },
    DkLeague { id: "72061", sport: "boxing", league: "BOXING" },
];

static DK_CLIENT: OnceLock<wreq::Client> = OnceLock::new();

fn dk_client() -> &'static wreq::Client {
    DK_CLIENT.get_or_init(|| {
        wreq::Client::builder()
            .emulation(Emulation::Chrome137)
            .connect_timeout(Duration::from_secs(8))
            .timeout(Duration::from_secs(25))
            .build()
            .expect("failed to build DraftKings wreq Chrome137 client")
    })
}

enum DkErr {
    NotFound,
    Failed(String),
}

async fn dk_get_json(url: &str) -> Result<(Value, usize), DkErr> {
    let client = dk_client();
    let mut last = String::new();
    for attempt in 0..3u32 {
        let sent = client
            .get(url)
            .header("user-agent", DK_USER_AGENT)
            .header("accept", "application/json")
            .header("origin", DK_ORIGIN)
            .header("referer", DK_REFERER)
            .send()
            .await;
        match sent {
            Ok(resp) => {
                let status = resp.status().as_u16();
                if status == 200 {
                    match resp.bytes().await {
                        Ok(bytes) => {
                            let len = bytes.len();
                            match serde_json::from_slice::<Value>(bytes.as_ref()) {
                                Ok(v) => return Ok((v, len)),
                                Err(e) => last = format!("JSON:{e}"),
                            }
                        }
                        Err(e) => last = format!("BODY:{e}"),
                    }
                } else if status == 404 || status == 410 {
                    return Err(DkErr::NotFound);
                } else {
                    last = format!("HTTP_{status}");
                }
            }
            Err(e) => last = format!("TRANSPORT:{e}"),
        }
        if attempt < 2 {
            tokio::time::sleep(Duration::from_millis(400 * (1u64 << attempt))).await;
        }
    }
    Err(DkErr::Failed(if last.is_empty() { "UNKNOWN".to_string() } else { last }))
}

fn ident_field(obj: &Value, key: &str) -> String {
    match obj.get(key) {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn arr<'a>(obj: &'a Value, key: &str) -> &'a [Value] {
    obj.get(key)
        .and_then(Value::as_array)
        .map(|v| v.as_slice())
        .unwrap_or(&[])
}

fn parse_american(raw: Option<&Value>) -> Option<i32> {
    let text = match raw? {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        Value::Null => return None,
        _ => return None,
    };
    if text.is_empty() {
        return None;
    }
    let normalized = text.replace('\u{2212}', "-");
    let normalized = normalized.strip_prefix('+').unwrap_or(&normalized);
    if normalized.eq_ignore_ascii_case("EVEN") || normalized.eq_ignore_ascii_case("EV") {
        return Some(100);
    }
    let val = normalized.parse::<f64>().ok()?;
    if !val.is_finite() {
        return None;
    }
    let iv = val.round() as i32;
    if iv.abs() >= 100 {
        Some(iv)
    } else {
        None
    }
}

fn parse_decimal(sel: &Value, american: Option<i32>) -> Option<f64> {
    if let Some(d) = sel.get("trueOdds").and_then(Value::as_f64) {
        if d.is_finite() && d > 1.0001 {
            return Some((d * 1_000_000.0).round() / 1_000_000.0);
        }
    }
    if let Some(s) = sel.pointer("/displayOdds/decimal").and_then(Value::as_str) {
        if let Ok(d) = s.trim().parse::<f64>() {
            if d.is_finite() && d > 1.0001 {
                return Some((d * 1_000_000.0).round() / 1_000_000.0);
            }
        }
    }
    let a = american?;
    let d = if a > 0 {
        1.0 + a as f64 / 100.0
    } else {
        1.0 + 100.0 / (a.abs() as f64)
    };
    Some((d * 1_000_000.0).round() / 1_000_000.0)
}

fn value_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// Expand DraftKings rotation abbreviations (`SEA Seahawks` -> `Seattle Seahawks`) so the
/// canonical team keys marry with FanDuel / BetRivers / Bally Bet full-name fixtures.
fn expand_dk_team(raw: &str) -> String {
    let raw = raw.trim();
    let mut parts = raw.splitn(2, ' ');
    let first = parts.next().unwrap_or("");
    if let Some(rest) = parts.next() {
        if let Some(city) = dk_city_for_abbr(&first.to_ascii_uppercase()) {
            return format!("{city} {rest}");
        }
    }
    raw.to_string()
}

fn dk_city_for_abbr(abbr: &str) -> Option<&'static str> {
    Some(match abbr {
        // NFL
        "ARI" => "Arizona",
        "ATL" => "Atlanta",
        "BAL" => "Baltimore",
        "BUF" => "Buffalo",
        "CAR" => "Carolina",
        "CHI" | "CHC" | "CWS" => "Chicago",
        "CIN" => "Cincinnati",
        "CLE" => "Cleveland",
        "DAL" => "Dallas",
        "DEN" => "Denver",
        "DET" => "Detroit",
        "GB" => "Green Bay",
        "HOU" => "Houston",
        "IND" => "Indianapolis",
        "JAX" => "Jacksonville",
        "KC" => "Kansas City",
        "LAC" | "LAR" | "LA" | "LAA" | "LAD" => "Los Angeles",
        "LV" => "Las Vegas",
        "MIA" => "Miami",
        "MIN" => "Minnesota",
        "NE" => "New England",
        "NO" | "NOP" => "New Orleans",
        "NY" | "NYG" | "NYJ" | "NYK" | "NYI" | "NYR" | "NYM" | "NYY" => "New York",
        "BKN" => "Brooklyn",
        "CHA" => "Charlotte",
        "GS" | "GSW" => "Golden State",
        "OKC" => "Oklahoma City",
        "ORL" => "Orlando",
        "PHI" => "Philadelphia",
        "PHX" => "Phoenix",
        "POR" => "Portland",
        "SAC" => "Sacramento",
        "SA" | "SAS" => "San Antonio",
        "SEA" => "Seattle",
        "SF" => "San Francisco",
        "SJ" => "San Jose",
        "STL" => "St. Louis",
        "TB" => "Tampa Bay",
        "TEN" => "Tennessee",
        "TOR" => "Toronto",
        "UTA" => "Utah",
        "VAN" => "Vancouver",
        "WAS" | "WSH" => "Washington",
        "WPG" => "Winnipeg",
        "ANA" => "Anaheim",
        "CBJ" => "Columbus",
        "EDM" => "Edmonton",
        "FLA" => "Florida",
        "MTL" => "Montreal",
        "NJ" => "New Jersey",
        "NSH" => "Nashville",
        "OTT" => "Ottawa",
        "PIT" => "Pittsburgh",
        "VGK" => "Vegas",
        "SD" => "San Diego",
        "TEX" => "Texas",
        _ => return None,
    })
}

#[derive(Clone)]
struct DkEventInfo {
    id: String,
    name: String,
    away: String,
    home: String,
    start_iso: String,
    is_live: bool,
    sport: String,
    league: String,
}

fn event_is_live(ev: &Value) -> bool {
    let status = ev
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_uppercase();
    if status.contains("STARTED")
        || status.contains("LIVE")
        || status.contains("INPROGRESS")
        || status.contains("IN_PROGRESS")
    {
        return true;
    }
    if ev.get("liveGameState").map(|v| !v.is_null()).unwrap_or(false) {
        return true;
    }
    arr(ev, "tags").iter().any(|t| {
        let u = t.as_str().unwrap_or("").to_ascii_uppercase();
        u == "LIVE" || u == "INPLAY" || u == "IN_PLAY"
    })
}

fn extract_teams(ev: &Value) -> (String, String) {
    let mut away = String::new();
    let mut home = String::new();
    for p in arr(ev, "participants") {
        let nm = p.get("name").and_then(Value::as_str).unwrap_or("").trim();
        if nm.is_empty() {
            continue;
        }
        let role = p
            .get("venueRole")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_uppercase();
        if role == "HOME" && home.is_empty() {
            home = nm.to_string();
        } else if (role == "AWAY" || role == "VISITOR") && away.is_empty() {
            away = nm.to_string();
        }
    }
    let name = ev.get("name").and_then(Value::as_str).unwrap_or("");
    if away.is_empty() || home.is_empty() {
        let (a, h) = split_matchup(name);
        if away.is_empty() {
            away = a;
        }
        if home.is_empty() {
            home = h;
        }
    }
    (expand_dk_team(&away), expand_dk_team(&home))
}

fn parse_event_info(ev: &Value, lg: &DkLeague) -> Option<DkEventInfo> {
    let id = ident_field(ev, "id");
    if id.is_empty() {
        return None;
    }
    let name = ev.get("name").and_then(Value::as_str).unwrap_or("").to_string();
    let start_iso = ev
        .get("startEventDate")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let (away, home) = extract_teams(ev);
    Some(DkEventInfo {
        id,
        name,
        away,
        home,
        start_iso,
        is_live: event_is_live(ev),
        sport: lg.sport.to_string(),
        league: lg.league.to_string(),
    })
}

fn build_event_map(doc: &Value, lg: &DkLeague) -> HashMap<String, DkEventInfo> {
    let mut out = HashMap::new();
    for ev in arr(doc, "events") {
        if let Some(info) = parse_event_info(ev, lg) {
            out.insert(info.id.clone(), info);
        }
    }
    out
}

fn refine_dk_family(fam: String, mt_name: &str, market_name: &str) -> String {
    if !fam.starts_with("book_raw_") {
        return fam;
    }
    let blob = format!("{} {}", mt_name, market_name).to_ascii_lowercase();
    let rules: &[(&str, &[&str])] = &[
        ("rush_rec_yards", &["rushing and receiving yards", "rush + rec"]),
        ("points", &["points milestones", "player total points"]),
        ("rebounds", &["rebounds milestones", "player total rebounds"]),
        ("assists", &["assists milestones", "player total assists"]),
        ("threes_made", &["three pointers made", "threes milestones"]),
        ("shots_on_goal", &["shots on target", "player shots on goal"]),
        ("passing_yards", &["passing yards milestones"]),
        ("passing_tds", &["passing touchdowns milestones"]),
        ("rushing_yards", &["rushing yards milestones"]),
        ("receiving_yards", &["receiving yards milestones"]),
        ("receptions", &["receptions milestones"]),
    ];
    for (name, keys) in rules {
        if keys.iter().any(|k| blob.contains(k)) {
            return format!("prop_{name}");
        }
    }
    fam
}

fn subject_for(
    family: &str,
    label: &str,
    market_name: &str,
    sel: &Value,
) -> String {
    if family.starts_with("prop_") || family.starts_with("book_raw_") {
        let part = arr(sel, "participants")
            .first()
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !part.trim().is_empty() {
            return norm_text(part);
        }
        return norm_text(market_name);
    }
    match family {
        "moneyline" | "moneyline_3way" | "spread" | "alt_spread" => {
            if label.eq_ignore_ascii_case("draw") || label.eq_ignore_ascii_case("tie") {
                "draw".to_string()
            } else {
                norm_team(&expand_dk_team(label))
            }
        }
        "total" | "alt_total" => "game".to_string(),
        "team_total" => {
            if let Some((team_part, _)) = market_name.split_once(':') {
                let t = team_part.trim();
                if !t.is_empty() {
                    return norm_team(&expand_dk_team(t));
                }
            }
            "game".to_string()
        }
        _ => {
            let part = arr(sel, "participants")
                .first()
                .and_then(|p| p.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !part.trim().is_empty() {
                norm_text(part)
            } else {
                norm_text(label)
            }
        }
    }
}

fn parse_doc_offers(
    doc: &Value,
    events: &HashMap<String, DkEventInfo>,
    filter_event: Option<&str>,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    let mut sel_by_market: HashMap<String, Vec<&Value>> = HashMap::new();
    for s in arr(doc, "selections") {
        let mid = ident_field(s, "marketId");
        if !mid.is_empty() {
            sel_by_market.entry(mid).or_default().push(s);
        }
    }

    let mut out = Vec::new();
    for m in arr(doc, "markets") {
        let mid = ident_field(m, "id");
        if mid.is_empty() {
            continue;
        }
        let eid = ident_field(m, "eventId");
        if eid.is_empty() {
            continue;
        }
        if let Some(f) = filter_event {
            if eid.as_str() != f {
                continue;
            }
        }
        let Some(ev) = events.get(&eid) else {
            continue;
        };
        if m.get("isSuspended").and_then(Value::as_bool).unwrap_or(false) {
            continue;
        }
        let Some(sels) = sel_by_market.get(&mid) else {
            continue;
        };
        let mt_name = m
            .pointer("/marketType/name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let mname = m.get("name").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let (raw_type_class, raw_name_class) = if mt_name.is_empty() {
            (mname.as_str(), mname.as_str())
        } else if mname.is_empty() {
            (mt_name.as_str(), mt_name.as_str())
        } else {
            (mt_name.as_str(), mname.as_str())
        };
        let (base_fam, period) = classify_market_family(raw_type_class, raw_name_class);
        let family = refine_dk_family(base_fam, &mt_name, &mname);
        let ev_key = canonical_event_key(&ev.sport, &ev.away, &ev.home, &ev.start_iso);
        let rule = if family == "moneyline_3way" {
            "3way_reg"
        } else if ev.sport == "soccer"
            && matches!(
                family.as_str(),
                "moneyline" | "spread" | "total" | "alt_spread" | "alt_total"
            )
        {
            "reg_90m"
        } else {
            "incl_ot"
        };

        for sel in sels {
            if sel.get("isSuspended").and_then(Value::as_bool).unwrap_or(false) {
                continue;
            }
            let sid = ident_field(sel, "id");
            if sid.is_empty() {
                continue;
            }
            let label = sel.get("label").and_then(Value::as_str).unwrap_or("").trim().to_string();
            if label.is_empty() {
                continue;
            }
            let american = parse_american(sel.pointer("/displayOdds/american"));
            let Some(dec) = parse_decimal(sel, american) else {
                continue;
            };
            if dec <= 1.0001 {
                continue;
            }
            let american = american.or_else(|| decimal_to_american(dec));
            let points = value_f64(sel.get("points"));
            let handicap = if points == Some(0.0)
                && matches!(
                    family.as_str(),
                    "moneyline" | "moneyline_3way" | "btts" | "draw_no_bet" | "double_chance"
                ) {
                None
            } else {
                points
            };
            let subject = subject_for(&family, &label, &mname, sel);
            let stat_family = family.strip_prefix("prop_").unwrap_or(family.as_str());
            let has_digit = label.chars().any(|c| c.is_ascii_digit());
            let pred_label = if matches!(
                family.as_str(),
                "moneyline" | "moneyline_3way" | "spread" | "alt_spread"
            ) && !label.eq_ignore_ascii_case("draw")
                && !label.eq_ignore_ascii_case("tie")
            {
                expand_dk_team(&label)
            } else {
                label.clone()
            };
            let pred_in = if family.starts_with("prop_") && !has_digit {
                format!("{pred_label} {mname}")
            } else {
                pred_label
            };
            let (canonical_predicate, equiv_mode) =
                parse_discrete_predicate(stat_family, &pred_in, handicap);

            out.push(CanonicalOffer {
                book: "draftkings".to_string(),
                sport: norm_sport(&ev.sport),
                league: ev.league.clone(),
                event_id_raw: ev.id.clone(),
                event_name: ev.name.clone(),
                away_team: ev.away.clone(),
                home_team: ev.home.clone(),
                start_time_utc: ev.start_iso.clone(),
                is_live: ev.is_live,
                market_id_raw: mid.clone(),
                raw_market_type: mt_name.clone(),
                raw_market_name: mname.clone(),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: family.clone(),
                period: period.clone(),
                subject,
                canonical_predicate,
                equiv_mode,
                settlement_rule: rule.to_string(),
                selection_id_raw: sid,
                selection_raw: label,
                handicap,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: american,
                limit_usd: None,
                observed_at_ms: observed_ms,
            });
        }
    }
    out
}

fn build_result(
    engine: &str,
    t0: Instant,
    observed_offers: Vec<CanonicalOffer>,
    http_requests: usize,
    raw_bytes: usize,
    errors: usize,
    upstream_events: Option<usize>,
    captured_events: usize,
) -> BookCycleResult {
    let offers = observed_offers;
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let sports: HashSet<&str> = offers.iter().map(|o| o.sport.as_str()).collect();
    let prop_offers = offers
        .iter()
        .filter(|o| o.canonical_market_family.starts_with("prop_"))
        .count();
    let discrete_equiv_offers = offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
    BookCycleResult {
        telemetry: BookTelemetry {
            book: "draftkings".to_string(),
            engine: engine.to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: upstream_events,
            captured_events: if captured_events > 0 { captured_events } else { events.len() },
            completeness_pct: if errors == 0 { 100.0 } else { 0.0 },
            total_offers: offers.len(),
            prop_offers,
            discrete_equiv_offers,
            offers_with_limit_usd: 0,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}

/// Tier-0 fast lane: all 20 league roots, board Moneyline/Spread/Total/etc. every ~3s.
pub async fn scrape_draftkings_board(_client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let results: Vec<(usize, Result<(Value, usize), DkErr>)> =
        stream::iter(0..DK_LEAGUES.len())
            .map(|idx| async move {
                let url = format!("{DK_BASE}/leagues/{}", DK_LEAGUES[idx].id);
                (idx, dk_get_json(&url).await)
            })
            .buffer_unordered(8)
            .collect()
            .await;

    let mut dedup: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut http_requests = 0usize;
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    for (idx, res) in results {
        http_requests += 1;
        let lg = &DK_LEAGUES[idx];
        match res {
            Ok((doc, bytes)) => {
                raw_bytes += bytes;
                let events = build_event_map(&doc, lg);
                if events.is_empty() {
                    continue;
                }
                for o in parse_doc_offers(&doc, &events, None, observed_ms) {
                    dedup.insert(format!("{}|{}", o.market_id_raw, o.selection_id_raw), o);
                }
            }
            Err(DkErr::NotFound) => {}
            Err(DkErr::Failed(_)) => errors += 1,
        }
    }
    build_result(
        "draftkings_direct_wreq_chrome137_tier0",
        t0,
        dedup.into_values().collect(),
        http_requests,
        raw_bytes,
        errors,
        None,
        0,
    )
}

fn collect_event_tabs(root_doc: &Value) -> Vec<(String, String)> {
    const DENY: &[&str] = &[
        "Futures",
        "Awards",
        "Playoffs",
        "Wins",
        "Weekly Specials",
        "Season Specials",
        "Team Specials",
        "Player Futures",
        "Draft",
        "DK Squares",
    ];
    let mut cats: HashMap<String, String> = HashMap::new();
    for c in arr(root_doc, "categories") {
        let id = ident_field(c, "id");
        let name = c.get("name").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if !id.is_empty() {
            cats.insert(id, name);
        }
    }
    let mut out = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    for sc in arr(root_doc, "subcategories") {
        let sid = ident_field(sc, "id");
        let cid = ident_field(sc, "categoryId");
        if sid.is_empty() || cid.is_empty() {
            continue;
        }
        if !seen.insert((cid.clone(), sid.clone())) {
            continue;
        }
        let cname = cats.get(&cid).map(|s| s.as_str()).unwrap_or("");
        if DENY.iter().any(|d| d.eq_ignore_ascii_case(cname.trim())) {
            continue;
        }
        out.push((cid, sid));
    }
    out
}

/// Deep lane: top live/upcoming events x all event-scoped league tabs (props, alts, game props).
pub async fn scrape_draftkings_deep(_client: &Client, max_events: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let cap = max_events.clamp(1, 8);

    let root_results: Vec<(usize, Result<(Value, usize), DkErr>)> =
        stream::iter(0..DK_LEAGUES.len())
            .map(|idx| async move {
                let url = format!("{DK_BASE}/leagues/{}", DK_LEAGUES[idx].id);
                (idx, dk_get_json(&url).await)
            })
            .buffer_unordered(8)
            .collect()
            .await;

    let mut roots: Vec<(usize, Value)> = Vec::new();
    let mut http_requests = 0usize;
    let mut raw_bytes = 0usize;
    let mut errors = 0usize;
    for (idx, res) in root_results {
        http_requests += 1;
        match res {
            Ok((doc, bytes)) => {
                raw_bytes += bytes;
                roots.push((idx, doc));
            }
            Err(DkErr::NotFound) => {}
            Err(DkErr::Failed(_)) => errors += 1,
        }
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut cands: Vec<(u8, usize, DkEventInfo)> = Vec::new();
    for (idx, doc) in &roots {
        let lg = &DK_LEAGUES[*idx];
        for ev in arr(doc, "events") {
            let Some(info) = parse_event_info(ev, lg) else {
                continue;
            };
            if info.away.is_empty() || info.home.is_empty() {
                continue;
            }
            if !seen.insert(info.id.clone()) {
                continue;
            }
            let live_rank = if info.is_live { 0u8 } else { 1u8 };
            cands.push((live_rank, *idx, info));
        }
    }
    cands.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.start_iso.cmp(&b.2.start_iso))
    });
    let targets: Vec<(usize, DkEventInfo)> = cands
        .into_iter()
        .take(cap)
        .map(|(_, idx, info)| (idx, info))
        .collect();

    let mut dedup: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut captured_events = 0usize;
    let upstream_events = targets.len();

    for (li, info) in &targets {
        let root_doc = roots
            .iter()
            .find(|(i, _)| i == li)
            .map(|(_, d)| d);
        let lg = &DK_LEAGUES[*li];
        let mut ev_map: HashMap<String, DkEventInfo> = HashMap::new();
        ev_map.insert(info.id.clone(), info.clone());

        let base_url = format!("{DK_BASE}/events/{}/categories", info.id);
        http_requests += 1;
        match dk_get_json(&base_url).await {
            Ok((doc, bytes)) => {
                raw_bytes += bytes;
                for o in parse_doc_offers(&doc, &ev_map, Some(&info.id), observed_ms) {
                    dedup.insert(format!("{}|{}", o.market_id_raw, o.selection_id_raw), o);
                }
            }
            Err(DkErr::NotFound) => {}
            Err(DkErr::Failed(_)) => errors += 1,
        }

        let tabs = root_doc.map(collect_event_tabs).unwrap_or_default();
        if !tabs.is_empty() {
            let lid = lg.id;
            let tab_results: Vec<Result<(Value, usize), DkErr>> =
                stream::iter(tabs.into_iter().take(220))
                    .map(|(cid, sid)| async move {
                        let url = format!(
                            "{DK_BASE}/leagues/{lid}/categories/{cid}/subcategories/{sid}"
                        );
                        dk_get_json(&url).await
                    })
                    .buffer_unordered(8)
                    .collect()
                    .await;
            for tr in tab_results {
                http_requests += 1;
                match tr {
                    Ok((doc, bytes)) => {
                        raw_bytes += bytes;
                        for o in parse_doc_offers(&doc, &ev_map, Some(&info.id), observed_ms) {
                            dedup
                                .insert(format!("{}|{}", o.market_id_raw, o.selection_id_raw), o);
                        }
                    }
                    Err(DkErr::NotFound) => {}
                    Err(DkErr::Failed(_)) => errors += 1,
                }
            }
        }
        captured_events += 1;
    }

    build_result(
        "draftkings_direct_wreq_chrome137_deep",
        t0,
        dedup.into_values().collect(),
        http_requests,
        raw_bytes,
        errors,
        Some(upstream_events),
        captured_events,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_league() -> DkLeague {
        DkLeague { id: "88808", sport: "football", league: "NFL" }
    }

    #[test]
    fn test_draftkings_parses_board_offers_with_native_ids_and_team_expansion() {
        let doc = json!({
            "events": [{
                "id": "34118079",
                "name": "SEA Seahawks @ PHI Eagles",
                "startEventDate": "2026-12-19T22:00:00.0000000Z",
                "participants": [
                    {"name": "PHI Eagles", "venueRole": "Home"},
                    {"name": "SEA Seahawks", "venueRole": "Away"}
                ]
            }],
            "markets": [
                {"id": "1_84695512", "eventId": "34118079", "name": "Moneyline", "marketType": {"id": "1_0", "name": "Moneyline"}, "isSuspended": false},
                {"id": "2_84695512", "eventId": "34118079", "name": "Spread", "marketType": {"id": "2_0", "name": "Spread"}, "isSuspended": false},
                {"id": "3_84695512", "eventId": "34118079", "name": "Total", "marketType": {"id": "3_0", "name": "Total"}, "isSuspended": false},
                {"id": "4_84695512", "eventId": "34118079", "name": "Moneyline", "marketType": {"id": "1_0", "name": "Moneyline"}, "isSuspended": true}
            ],
            "selections": [
                {"id": "0ML84695512_3", "marketId": "1_84695512", "label": "SEA Seahawks", "displayOdds": {"american": "\u{2212}108", "decimal": "1.92"}, "trueOdds": 1.92592593, "points": null, "outcomeType": "Away", "isSuspended": false},
                {"id": "0ML84695512_1", "marketId": "1_84695512", "label": "PHI Eagles", "displayOdds": {"american": "+473", "decimal": "5.73"}, "outcomeType": "Home", "isSuspended": false},
                {"id": "0HC84695512N1150_3", "marketId": "2_84695512", "label": "SEA Seahawks", "displayOdds": {"american": "\u{2212}110", "decimal": "1.91"}, "points": -11.5, "outcomeType": "Away", "isSuspended": false},
                {"id": "0HC84695512P1150_1", "marketId": "2_84695512", "label": "PHI Eagles", "displayOdds": {"american": "\u{2212}110", "decimal": "1.91"}, "points": 11.5, "outcomeType": "Home", "isSuspended": false},
                {"id": "0OU84695512O385_3", "marketId": "3_84695512", "label": "Over", "displayOdds": {"american": "\u{2212}115", "decimal": "1.87"}, "points": 38.5, "outcomeType": "Over", "isSuspended": false},
                {"id": "0OU84695512U385_1", "marketId": "3_84695512", "label": "Under", "displayOdds": {"american": "\u{2212}105", "decimal": "1.95"}, "points": 38.5, "outcomeType": "Under", "isSuspended": false},
                {"id": "susp1", "marketId": "4_84695512", "label": "SEA Seahawks", "displayOdds": {"american": "-108"}, "isSuspended": false}
            ]
        });
        let lg = test_league();
        let events = build_event_map(&doc, &lg);
        let offers = parse_doc_offers(&doc, &events, None, 1797500000000);
        assert_eq!(offers.len(), 6);
        assert!(offers.iter().all(|o| o.book == "draftkings"));
        assert!(offers.iter().all(|o| o.event_id_raw == "34118079"));
        assert!(offers.iter().all(|o| o.away_team == "Seattle Seahawks"));
        assert!(offers.iter().all(|o| o.home_team == "Philadelphia Eagles"));
        assert!(offers.iter().all(|o| o.canonical_event_key.contains("seattle seahawks")));
        let ml = offers
            .iter()
            .find(|o| o.selection_id_raw == "0ML84695512_3")
            .expect("moneyline offer");
        assert_eq!(ml.canonical_market_family, "moneyline");
        assert_eq!(ml.price_american, Some(-108));
        assert_eq!(ml.subject, "seattle seahawks");
        assert_eq!(ml.canonical_predicate, "SEL:seattle seahawks");
        let spread = offers
            .iter()
            .find(|o| o.selection_id_raw == "0HC84695512N1150_3")
            .expect("spread offer");
        assert_eq!(spread.canonical_market_family, "spread");
        assert_eq!(spread.handicap, Some(-11.5));
        assert_eq!(spread.canonical_predicate, "HCP:-11.5");
        let total = offers
            .iter()
            .find(|o| o.selection_id_raw == "0OU84695512O385_3")
            .expect("total offer");
        assert_eq!(total.canonical_market_family, "total");
        assert_eq!(total.subject, "game");
        assert_eq!(total.canonical_predicate, "GT:38.5:no_push");
    }

    #[test]
    fn test_draftkings_player_prop_and_three_way_moneyline() {
        let lg = DkLeague { id: "40253", sport: "soccer", league: "EPL" };
        let doc = json!({
            "events": [{
                "id": "35156249",
                "name": "Newcastle vs Brentford",
                "startEventDate": "2026-12-19T12:30:00.0000000Z",
                "participants": [
                    {"name": "Brentford", "venueRole": "Home"},
                    {"name": "Newcastle", "venueRole": "Away"}
                ]
            }],
            "markets": [
                {"id": "ml3", "eventId": "35156249", "name": "Moneyline", "marketType": {"name": "Moneyline"}, "isSuspended": false},
                {"id": "py", "eventId": "35156249", "name": "Sam Darnold Passing Yards", "marketType": {"name": "Passing Yards Milestones"}, "isSuspended": false}
            ],
            "selections": [
                {"id": "ml3-a", "marketId": "ml3", "label": "Newcastle", "displayOdds": {"american": "+260"}, "outcomeType": "Away", "isSuspended": false},
                {"id": "ml3-d", "marketId": "ml3", "label": "Draw", "displayOdds": {"american": "+285"}, "outcomeType": "Tie", "isSuspended": false},
                {"id": "ml3-h", "marketId": "ml3", "label": "Brentford", "displayOdds": {"american": "-105"}, "outcomeType": "Home", "isSuspended": false},
                {"id": "py-1", "marketId": "py", "label": "220+", "displayOdds": {"american": "-198"}, "participants": [{"name": "Sam Darnold"}], "isSuspended": false}
            ]
        });
        let events = build_event_map(&doc, &lg);
        let offers = parse_doc_offers(&doc, &events, None, 1797500000000);
        assert_eq!(offers.len(), 4);
        let dl = offers.iter().find(|o| o.selection_id_raw == "ml3-d").expect("draw");
        assert_eq!(dl.subject, "draw");
        assert_eq!(dl.canonical_market_family, "moneyline");
        assert_eq!(dl.settlement_rule, "reg_90m");
        let prop = offers.iter().find(|o| o.selection_id_raw == "py-1").expect("prop");
        assert_eq!(prop.canonical_market_family, "prop_passing_yards");
        assert_eq!(prop.subject, "sam darnold");
        assert_eq!(prop.settlement_rule, "incl_ot");
    }
}
