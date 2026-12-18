//! Book #1 Modular Async HTTP/2 Rust Engine: FanDuel (ALL 14 Sports + Dynamic ALL-TAB Deep Crawl).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_error, short_reqwest_err, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const FD_DEFAULT_STATE: &str = "az";

/// Board-lane matchups (priority, sport, event id) from the latest Tier-0 cycle, so the deep lane does not
/// re-fetch all board pages (which doubled the request burst on the same host).
static FD_BOARD_MATCHUPS: Mutex<(i64, Vec<(u8, String, String)>)> = Mutex::new((0, Vec::new()));
const FD_BOARD_MATCHUPS_MAX_AGE_MS: i64 = 60_000;

/// Per-host pacing for the deep lane only (Tier-0 never waits on it). `FANDUEL_DEEP_HOST_PERMITS`, default 8.
fn fd_deep_sem() -> &'static tokio::sync::Semaphore {
    static SEM: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    SEM.get_or_init(|| {
        let n = std::env::var("FANDUEL_DEEP_HOST_PERMITS")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(8);
        tokio::sync::Semaphore::new(n)
    })
}

/// Board pages FanDuel answered with 404 (a league page out of season) and when to ask again (ms).
static FD_ABSENT_PAGES: Mutex<BTreeMap<String, i64>> = Mutex::new(BTreeMap::new());
const FD_ABSENT_RECHECK_MS: i64 = 600_000;

/// Tier-0 board GET. All ~22 board pages share one HTTP/2 connection, so one dropped connection fails them
/// all at once (seen as "21 errors" cycles); such a page is fetched once more on a fresh connection.
/// HTTP status errors are not retried. The normal path is unchanged.
async fn fd_board_get(client: &Client, url: &str) -> Result<Vec<u8>, String> {
    let mut last_err = String::new();
    for attempt in 0..2u8 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        match client.get(url).send().await {
            Ok(resp) if !resp.status().is_success() => return Err(format!("HTTP {}", resp.status().as_u16())),
            Ok(resp) => match resp.bytes().await {
                Ok(b) => return Ok(b.to_vec()),
                Err(e) => last_err = short_reqwest_err(e),
            },
            Err(e) => last_err = short_reqwest_err(e),
        }
    }
    Err(last_err)
}

/// Deep-lane GET + JSON parse under the per-host semaphore, with exactly one retry after 400 ms
/// (non-2xx, transport or parse failure). Returns (body bytes, json, attempts).
async fn fd_deep_json(client: &Client, url: &str) -> Result<(usize, Value, usize), String> {
    let mut last_err = String::from("not attempted");
    for attempt in 0..2usize {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        let _permit = fd_deep_sem().acquire().await.map_err(|e| e.to_string())?;
        match client.get(url).send().await {
            Ok(resp) => {
                let status = resp.status();
                if !status.is_success() {
                    last_err = format!("http {status}");
                    continue;
                }
                match resp.bytes().await {
                    Ok(b) => match serde_json::from_slice::<Value>(&b) {
                        Ok(v) => return Ok((b.len(), v, attempt + 1)),
                        Err(e) => last_err = e.to_string(),
                    },
                    Err(e) => last_err = e.to_string(),
                }
            }
            Err(e) => last_err = e.to_string(),
        }
    }
    Err(last_err)
}

fn resolve_fd_base() -> String {
    let st = std::env::var("FANDUEL_STATE")
        .ok()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| s.len() == 2 && s.chars().all(|c| c.is_ascii_alphabetic()))
        .unwrap_or_else(|| FD_DEFAULT_STATE.to_string());
    format!("https://sbapi.{st}.sportsbook.fanduel.com/api")
}

const FD_CUSTOM_PAGES: &[(&str, &str)] = &[
    ("nfl", "football"),
    ("nba", "basketball"),
    ("nhl", "hockey"),
    ("mlb", "baseball"),
    ("ncaaf", "football"),
    ("ncaab", "basketball"),
    ("wncaab", "basketball"),
    ("soccer", "soccer"),
];

/// Reads FanDuel's public web guest app key from env (`FANDUEL_PUBLIC_AK`) so zero
/// client-key constants are embedded in source (closing CODEX-26 hygiene audit).
fn resolve_fd_ak() -> Option<String> {
    std::env::var("FANDUEL_PUBLIC_AK")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

const FD_SPORTS: &[(&str, &str)] = &[
    ("6423", "football"),
    ("7522", "basketball"),
    ("7524", "hockey"),
    ("7511", "baseball"),
    ("1", "soccer"),
    ("2", "tennis"),
    ("3", "golf"),
    ("26420387", "mma"),
    ("6", "boxing"),
    ("4", "cricket"),
    ("5", "rugby"),
    ("3503", "darts"),
    ("6422", "snooker"),
    ("2593174", "table_tennis"),
];

fn tab_route(title: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = true;
    for ch in title.chars() {
        let c = ch.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() {
            out.push(c);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    // FanDuel's "Same Game Parlay™" tab route requires the terminal hyphen (`same-game-parlay-`).
    if title.ends_with('\u{2122}') && !trimmed.is_empty() {
        format!("{trimmed}-")
    } else {
        trimmed
    }
}

pub fn parse_attachments(att: &Value, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let events = att.get("events").and_then(|v| v.as_object());
    let comps = att.get("competitions").and_then(|v| v.as_object());
    let mut combined_markets: Vec<(&String, &Value)> = Vec::new();
    if let Some(m) = att.get("markets").and_then(|v| v.as_object()) {
        combined_markets.extend(m.iter());
    }
    if let Some(m) = att.get("sportsBookMarkets").and_then(|v| v.as_object()) {
        combined_markets.extend(m.iter());
    }
    if combined_markets.is_empty() {
        return Vec::new();
    }

    let mut offers = Vec::with_capacity(combined_markets.len() * 2);

    for (mid, m) in combined_markets {
        let status = m.get("marketStatus").and_then(|v| v.as_str()).unwrap_or("OPEN");
        if !status.eq_ignore_ascii_case("OPEN") && !status.eq_ignore_ascii_case("ACTIVE") {
            continue;
        }

        let ev_id = json_id_str(m.get("eventId"));

        let ev = events.and_then(|e| e.get(&ev_id));
        let comp_id = json_id_str(
            ev.and_then(|e| e.get("competitionId"))
                .or_else(|| m.get("competitionId")),
        );

        let league = comps
            .and_then(|c| c.get(&comp_id))
            .and_then(|c| c.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or(default_sport)
            .to_string();

        let ev_name = ev
            .and_then(|e| e.get("name"))
            .and_then(|v| v.as_str())
            .or_else(|| m.get("eventName").and_then(|v| v.as_str()))
            .unwrap_or("unknown")
            .to_string();

        let (away, home) = split_matchup(&ev_name);
        let start_iso = ev
            .and_then(|e| e.get("openDate"))
            .and_then(|v| v.as_str())
            .or_else(|| m.get("marketTime").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let is_live = m.get("inPlay").and_then(|v| v.as_bool()).unwrap_or(false)
            || ev.and_then(|e| e.get("inPlay")).and_then(|v| v.as_bool()).unwrap_or(false);

        let raw_mtype = m.get("marketType").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let raw_mname = m.get("marketName").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let (fam, period) = classify_market_family(&raw_mtype, &raw_mname);
        let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);
        let ev_key = canonical_event_key(default_sport, &away, &home, &start_iso);

        let rule = if fam == "moneyline_3way" {
            "3way_reg"
        } else if default_sport == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
            "reg_90m"
        } else {
            "incl_ot"
        }
        .to_string();

        let Some(runners) = m.get("runners").and_then(|v| v.as_array()) else {
            continue;
        };
        for r in runners {
            let r_status = r.get("runnerStatus").and_then(|v| v.as_str()).unwrap_or("ACTIVE");
            if !r_status.eq_ignore_ascii_case("ACTIVE") {
                continue;
            }
            let dec = r
                .pointer("/winRunnerOdds/trueOdds/decimalOdds/decimalOdds")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            if dec <= 1.0001 {
                continue;
            }
            let amer = r
                .pointer("/winRunnerOdds/americanDisplayOdds/americanOdds")
                .and_then(|v| v.as_i64())
                .map(|x| x as i32)
                .or_else(|| decimal_to_american(dec));

            let sel_raw = r.get("runnerName").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
            let mut hcp = r.get("handicap").and_then(|v| v.as_f64());
            if hcp == Some(0.0) && matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "btts" | "outright_future") {
                hcp = None;
            }

            let subject = if fam.starts_with("prop_") {
                let s_clean = sel_raw
                    .split(" - ")
                    .next()
                    .unwrap_or(&sel_raw)
                    .split(" Over ")
                    .next()
                    .unwrap_or(&sel_raw)
                    .split(" Under ")
                    .next()
                    .unwrap_or(&sel_raw);
                let n = norm_text(s_clean);
                if n.is_empty() { norm_text(&raw_mname) } else { n }
            } else if matches!(fam.as_str(), "total" | "alt_total") {
                "game".to_string()
            } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                norm_team(&sel_raw)
            } else {
                let n = norm_text(&sel_raw);
                if n.is_empty() { "game".to_string() } else { n }
            };

            let has_digit = sel_raw.chars().any(|c| c.is_ascii_digit());
            let pred_in = if fam.starts_with("prop_") && !has_digit {
                format!("{sel_raw} {raw_mname}")
            } else {
                sel_raw.clone()
            };
            let (pred, eq_mode) = parse_discrete_predicate(stat_name, &pred_in, hcp);

            offers.push(CanonicalOffer {
                book: "fanduel".to_string(),
                sport: norm_sport(default_sport),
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
                selection_id_raw: json_id_str(r.get("selectionId")),
                selection_raw: sel_raw,
                handicap: hcp,
                price_decimal: (dec * 10000.0).round() / 10000.0,
                price_american: amer,
                limit_usd: None,
                observed_at_ms: observed_ms,
            });
        }
    }
    offers
}

pub async fn scrape_fanduel(client: &Client, max_deep_events: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let Some(fd_ak) = resolve_fd_ak() else {
        return BookCycleResult {
            telemetry: BookTelemetry {
                book: "fanduel".to_string(),
                engine: "flutter_fanduel(env:FANDUEL_PUBLIC_AK_unset)".to_string(),
                cycle_ms: 0.0,
                tier0_ms: 0.0,
                http_requests: 0,
                raw_kb: 0.0,
                sports_active: 0,
                leagues_count: 0,
                upstream_total_events: None,
                captured_events: 0,
                completeness_pct: 0.0,
                total_offers: 0,
                prop_offers: 0,
                discrete_equiv_offers: 0,
                offers_with_limit_usd: 0,
                market_families_count: 0,
                errors_count: 0,
                masked_geo_blocked: false,
            },
            offers: Vec::new(),
        };
    };

    let fd_base = resolve_fd_base();
    let mut fd_pages: Vec<(String, String)> = FD_SPORTS
        .iter()
        .map(|(et_id, sp)| {
            (
                format!("{fd_base}/content-managed-page?page=SPORT&eventTypeId={et_id}&_ak={fd_ak}"),
                (*sp).to_string(),
            )
        })
        .collect();
    for (cp_id, sp) in FD_CUSTOM_PAGES {
        fd_pages.push((
            format!("{fd_base}/content-managed-page?page=CUSTOM&customPageId={cp_id}&_ak={fd_ak}"),
            (*sp).to_string(),
        ));
    }
    // Deep lane with a fresh board-lane matchup list: skip the Tier-0 pages entirely.
    let cached_matchups: Option<Vec<(u8, String, String)>> = if max_deep_events > 0 {
        let g = FD_BOARD_MATCHUPS.lock().unwrap_or_else(|e| e.into_inner());
        if !g.1.is_empty() && observed_ms - g.0 <= FD_BOARD_MATCHUPS_MAX_AGE_MS {
            Some(g.1.clone())
        } else {
            None
        }
    } else {
        None
    };
    if cached_matchups.is_some() {
        fd_pages.clear();
    }
    {
        let g = FD_ABSENT_PAGES.lock().unwrap_or_else(|e| e.into_inner());
        fd_pages.retain(|(url, _)| g.get(url).map_or(true, |until| observed_ms >= *until));
    }
    let sport_results: Vec<_> = stream::iter(fd_pages)
        .map(|(url, sp)| {
            let client = client.clone();
            async move {
                let bytes = match fd_board_get(&client, &url).await {
                    // The page does not exist right now: not a failure, and not asked for again for 10 minutes.
                    Err(e) if e == "HTTP 404" => {
                        let mut g = FD_ABSENT_PAGES.lock().unwrap_or_else(|e| e.into_inner());
                        g.insert(url.clone(), observed_ms + FD_ABSENT_RECHECK_MS);
                        return Ok((sp, Vec::new(), Vec::new(), 0));
                    }
                    other => other?,
                };
                let raw_len = bytes.len();
                let val: Value = serde_json::from_slice(&bytes).map_err(|e| format!("json: {e}"))?;
                let att = val.get("attachments").cloned().unwrap_or(Value::Null);
                let offs = parse_attachments(&att, &sp, observed_ms);
                let mut matchups: Vec<(u8, String, String)> = Vec::new();
                if let Some(evs) = att.get("events").and_then(|v| v.as_object()) {
                    let comps = att.get("competitions").and_then(|v| v.as_object());
                    for (eid, ev) in evs {
                        let nm = ev.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        if nm.contains(" @ ") || nm.contains(" v ") || nm.contains(" vs ") {
                            let is_live = ev.get("inPlay").and_then(|v| v.as_bool()).unwrap_or(false);
                            let cid = ev
                                .get("competitionId")
                                .map(|v| match v {
                                    Value::String(s) => s.clone(),
                                    Value::Number(n) => n.to_string(),
                                    _ => String::new(),
                                })
                                .unwrap_or_default();
                            let cname = comps
                                .and_then(|c| c.get(&cid))
                                .and_then(|c| c.get("name"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            let prio = if is_live {
                                0
                            } else if cname.contains("nfl") || cname.contains("nba") || cname.contains("nhl") {
                                1
                            } else if cname.contains("ncaa") || cname.contains("premier league") || cname.contains("ufc") {
                                2
                            } else {
                                3
                            };
                            matchups.push((prio, sp.clone(), eid.clone()));
                        }
                    }
                }
                Ok::<_, String>((sp, offs, matchups, raw_len))
            }
        })
        .buffer_unordered(16)
        .collect()
        .await;

    let tier0_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut matchups: Vec<(u8, String, String)> = Vec::new();
    let mut raw_bytes: usize = 0;
    let mut http_reqs: usize = 0;
    let mut errors: usize = 0;
    let mut active_sports: HashSet<String> = HashSet::new();

    for res in sport_results {
        match res {
            Ok((sp, offs, mlist, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
                matchups.extend(mlist);
            }
            Err(e) => {
                errors += 1;
                note_error("fanduel", &format!("board: {e}"));
            }
        }
    }

    if let Some(cached) = cached_matchups {
        matchups = cached;
    }
    matchups.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
    if max_deep_events == 0 && errors == 0 && !matchups.is_empty() {
        let mut g = FD_BOARD_MATCHUPS.lock().unwrap_or_else(|e| e.into_inner());
        *g = (observed_ms, matchups.clone());
    }
    let mut seen_eids: HashSet<String> = HashSet::new();
    let deep_targets: Vec<(String, String)> = matchups
        .into_iter()
        .filter(|(_, _, eid)| seen_eids.insert(eid.clone()))
        .take(max_deep_events)
        .map(|(_, sp, eid)| (sp, eid))
        .collect();

    if !deep_targets.is_empty() {
        let deep_results: Vec<_> = stream::iter(deep_targets)
            .map(|(sp, eid)| {
                let client = client.clone();
                let ak = fd_ak.clone();
                let base_host = fd_base.clone();
                async move {
                    let base_qs = format!(
                        "eventId={eid}&_ak={ak}&useCombinedTouchdownsVirtualMarket=true&useQuickBets=true&useQuickBetsMLB=true"
                    );
                    let base_url = format!("{base_host}/event-page?{base_qs}");
                    let (b0_len, v0, tries0) = fd_deep_json(&client, &base_url).await?;
                    let mut rb = b0_len;
                    let mut reqs = tries0;
                    let mut tab_errors = 0usize;
                    let mut offs = parse_attachments(v0.get("attachments").unwrap_or(&Value::Null), &sp, observed_ms);

                    let mut slugs: Vec<String> = Vec::new();
                    let mut seen: HashSet<String> = HashSet::from(["popular".to_string()]);
                    if let Some(tabs) = v0.pointer("/layout/tabs").and_then(|v| v.as_object()) {
                        for tobj in tabs.values() {
                            if let Some(title) = tobj.get("title").and_then(|v| v.as_str()) {
                                let sl = tab_route(title);
                                if !sl.is_empty() && seen.insert(sl.clone()) {
                                    slugs.push(sl);
                                }
                            }
                        }
                    }

                    let tab_futs: Vec<_> = stream::iter(slugs)
                        .map(|sl| {
                            let client = client.clone();
                            let sp = sp.clone();
                            let bq = base_qs.clone();
                            let host = base_host.clone();
                            async move {
                                let u = format!("{host}/event-page?{bq}&tab={sl}");
                                match fd_deep_json(&client, &u).await {
                                    Ok((len, val, tries)) => {
                                        let tab_offs = parse_attachments(val.get("attachments").unwrap_or(&Value::Null), &sp, observed_ms);
                                        Ok((len, tab_offs, tries))
                                    }
                                    Err(_) => Err(()),
                                }
                            }
                        })
                        .buffer_unordered(10)
                        .collect()
                        .await;

                    for item in tab_futs {
                        match item {
                            Ok((len, tab_offs, tries)) => {
                                reqs += tries;
                                rb += len;
                                offs.extend(tab_offs);
                            }
                            Err(()) => {
                                reqs += 2;
                                tab_errors += 1;
                            }
                        }
                    }
                    Ok::<_, String>((offs, rb, reqs, tab_errors))
                }
            })
            .buffer_unordered(8)
            .collect()
            .await;

        for r in deep_results {
            match r {
                Ok((offs, rb, reqs, tab_errs)) => {
                    http_reqs += reqs;
                    raw_bytes += rb;
                    errors += tab_errs;
                    for o in offs {
                        all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                    }
                }
                Err(_) => errors += 1,
            }
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let prop_offers = offers.iter().filter(|o| o.canonical_market_family.starts_with("prop_")).count();
    let discrete_equiv_offers = offers.iter().filter(|o| o.equiv_mode == "discrete_equiv").count();

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "fanduel".to_string(),
            engine: "flutter_fanduel".to_string(),
            cycle_ms: (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0,
            tier0_ms: (tier0_ms * 10.0).round() / 10.0,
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
    use crate::hub_push::HubVenuePublisher;

    #[test]
    fn test_fanduel_null_and_duplicate_ids_never_trigger_false_withdrawal() {
        let mk_att = |sel2: Value| {
            serde_json::json!({
                "events": { "1000": { "name": "POR @ DEN", "openDate": "2026-12-16T20:00:00Z", "competitionId": 10 } },
                "competitions": { "10": { "name": "NBA" } },
                "markets": {
                    "704.123": {
                        "eventId": 1000,
                        "marketName": "Total Points",
                        "marketType": "TOTAL",
                        "runners": [
                            {
                                "runnerName": "Over",
                                "handicap": 213.5,
                                "selectionId": 800,
                                "winRunnerOdds": { "trueOdds": { "decimalOdds": { "decimalOdds": 1.91 } } }
                            },
                            {
                                "runnerName": "Under",
                                "handicap": 213.5,
                                "selectionId": sel2,
                                "winRunnerOdds": { "trueOdds": { "decimalOdds": { "decimalOdds": 1.91 } } }
                            }
                        ]
                    }
                }
            })
        };

        let mut pub_fd = HubVenuePublisher::default();
        let baseline = parse_attachments(&mk_att(serde_json::json!(801)), "basketball", 1797385781129);
        assert_eq!(baseline.len(), 2);
        assert_eq!(baseline[0].selection_id_raw, "800");
        assert_eq!(baseline[1].selection_id_raw, "801");
        let b1 = pub_fd.prepare_batch("fanduel", &baseline, true).unwrap();
        assert_eq!(b1.envelope.upserts.len(), 2);
        pub_fd.commit_ack(b1);

        // JSON null selectionId -> empty string (NOT "null") -> sweep incomplete -> 0 false withdrawals!
        let null_sweep = parse_attachments(&mk_att(Value::Null), "basketball", 1797385782000);
        assert_eq!(null_sweep[1].selection_id_raw, "");
        assert!(pub_fd.prepare_batch("fanduel", &null_sweep, true).is_none());

        // Duplicate selectionId (800, 800) -> colliding sibling -> sweep incomplete -> 0 false withdrawals!
        let dup_sweep = parse_attachments(&mk_att(serde_json::json!(800)), "basketball", 1797385783000);
        assert_eq!(dup_sweep[1].selection_id_raw, "800");
        assert!(pub_fd.prepare_batch("fanduel", &dup_sweep, true).is_none());
    }

    #[test]
    fn test_fanduel_tab_route_preserves_sgp_trademark_hyphen_and_merges_sportsbook_markets() {
        assert_eq!(tab_route("Same Game Parlay\u{2122}"), "same-game-parlay-");
        assert_eq!(tab_route("Passing Props"), "passing-props");
        assert_eq!(tab_route("D/ST"), "d-st");
        let att = serde_json::json!({
            "events": { "36416008": { "name": "San Francisco 49ers @ Los Angeles Chargers", "openDate": "2026-12-18T01:16:00Z", "competitionId": 12282733 } },
            "competitions": { "12282733": { "name": "NFL" } },
            "sportsBookMarkets": {
                "704.999": {
                    "eventId": 36416008,
                    "marketName": "Moneyline",
                    "marketType": "MONEY_LINE",
                    "runners": [
                        { "runnerName": "San Francisco 49ers", "selectionId": 11, "winRunnerOdds": { "trueOdds": { "decimalOdds": { "decimalOdds": 1.15 } }, "americanDisplayOdds": { "americanOdds": -650 } } }
                    ]
                }
            }
        });
        let offs = parse_attachments(&att, "football", 1797535000000);
        assert_eq!(offs.len(), 1);
        assert_eq!(offs[0].market_id_raw, "704.999");
        assert_eq!(offs[0].selection_id_raw, "11");
    }
}
