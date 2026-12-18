//! Direct Native Rust Engine: BetMGM (Entain/bwin CDS API, keyless public web endpoints).
//!
//! Transport: `wreq 0.15.3` + BoringSSL with `Emulation::Chrome137` (TLS/HTTP2 fingerprint),
//! because BetMGM sits behind Cloudflare bot protection that rejects plain rustls TLS. No
//! credentials, no cookies, no CAPTCHA/WAF challenge solving: the only bootstrap is the public
//! client-config endpoint that embeds the current `x-bwin-accessid` in `msPreloader.groupingUrl`.
//!
//! Dual-lane layout (Playbook section 4):
//!   1. `scrape_betmgm_board` - Tier-0 fast lane (`offerMapping=Filtered`, tiny payloads) across
//!      the target competitions: Moneyline / Spread / Totals / period lines.
//!   2. `scrape_betmgm_deep` - Deep lane (`offerMapping=All`) for selected competitions:
//!      player props, team props, game props, alternate lines, exact native option ids.
//!
//! Every offer preserves native ids verbatim: `event_id_raw = fixture.id` (e.g. `6:44106`),
//! `market_id_raw = optionMarket.id`, `selection_id_raw = option.id`.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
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

const BGM_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36";
const BGM_PORTAL_ORIGIN: &str = "https://www.az.betmgm.com";
const BGM_PORTAL_REFERER: &str = "https://www.az.betmgm.com/en/sports";
const AID_TTL_MS: i64 = 300_000;

struct BgmComp {
    key: &'static str,
    sport_id: &'static str,
    competition_id: &'static str,
    sport: &'static str,
    league: &'static str,
}

/// Target BetMGM US competitions (Arizona skin; same numeric ids in every regulated state).
const BGM_COMPS: &[BgmComp] = &[
    BgmComp { key: "nfl", sport_id: "11", competition_id: "35", sport: "football", league: "NFL" },
    BgmComp { key: "nba", sport_id: "7", competition_id: "6004", sport: "basketball", league: "NBA" },
    BgmComp { key: "nhl", sport_id: "12", competition_id: "34", sport: "hockey", league: "NHL" },
    BgmComp { key: "mlb", sport_id: "23", competition_id: "75", sport: "baseball", league: "MLB" },
    BgmComp { key: "cfb", sport_id: "11", competition_id: "211", sport: "football", league: "CFB" },
    BgmComp { key: "cbb", sport_id: "7", competition_id: "264", sport: "basketball", league: "CBB" },
    BgmComp { key: "ncaaw", sport_id: "7", competition_id: "5241", sport: "basketball", league: "NCAAW" },
    BgmComp { key: "epl", sport_id: "4", competition_id: "102841", sport: "soccer", league: "EPL" },
    BgmComp { key: "ucl", sport_id: "4", competition_id: "102855", sport: "soccer", league: "UCL" },
    BgmComp { key: "laliga", sport_id: "4", competition_id: "102829", sport: "soccer", league: "LA LIGA" },
    BgmComp { key: "seriea", sport_id: "4", competition_id: "102846", sport: "soccer", league: "SERIE A" },
    BgmComp { key: "bundesliga", sport_id: "4", competition_id: "102842", sport: "soccer", league: "BUNDESLIGA" },
];

/// Default deep-lane competitions (`BETMGM_DEEP_COMPS` overrides, comma-separated keys).
const DEFAULT_DEEP_KEYS: &str = "nfl,nba,nhl,mlb,cfb,cbb,epl";

static BGM_CLIENT: OnceLock<wreq::Client> = OnceLock::new();
static BGM_AID_CACHE: OnceLock<Mutex<Option<(String, i64)>>> = OnceLock::new();

fn bgm_client() -> &'static wreq::Client {
    BGM_CLIENT.get_or_init(|| {
        wreq::Client::builder()
            .emulation(Emulation::Chrome137)
            .connect_timeout(Duration::from_secs(8))
            .timeout(Duration::from_secs(40))
            .build()
            .expect("failed to build BetMGM wreq Chrome137 client")
    })
}

fn bgm_state() -> String {
    let s = std::env::var("BETMGM_STATE")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "az".to_string());
    if s.len() == 2 && s.chars().all(|c| c.is_ascii_alphabetic()) {
        s
    } else {
        "az".to_string()
    }
}

fn aid_cache() -> &'static Mutex<Option<(String, i64)>> {
    BGM_AID_CACHE.get_or_init(|| Mutex::new(None))
}

fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let c = b as char;
        if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~') {
            out.push(c);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn bgm_get_json(url: &str) -> Result<(Value, usize), String> {
    let client = bgm_client();
    let mut last = String::new();
    for attempt in 0..3u32 {
        let sent = client
            .get(url)
            .header("user-agent", BGM_UA)
            .header("accept", "application/json, text/plain, */*")
            .header("origin", BGM_PORTAL_ORIGIN)
            .header("referer", BGM_PORTAL_REFERER)
            .header("x-bwin-browser-url", BGM_PORTAL_REFERER)
            .header("x-from-product", "host-app")
            .header("sports-api-version", "SportsAPIv2")
            .header("x-bwin-sports-api", "prod")
            .header("x-device-type", "desktop")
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
                    return Err(format!("HTTP_{status}"));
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
    Err(if last.is_empty() { "UNKNOWN".to_string() } else { last })
}

/// Extract `x-bwin-accessid` from BetMGM's public client-config (`msPreloader.groupingUrl`).
fn extract_access_id_from_config(cfg: &Value) -> Option<String> {
    let g = cfg
        .pointer("/msPreloader/groupingUrl")
        .and_then(Value::as_str)
        .unwrap_or("");
    if let Some(rest) = g.split("x-bwin-accessid=").nth(1) {
        let aid = rest.split('&').next().unwrap_or("").trim();
        if !aid.is_empty() {
            return Some(aid.to_string());
        }
    }
    None
}

async fn discover_access_id(state: &str) -> Result<String, String> {
    if let Ok(guard) = aid_cache().lock() {
        if let Some((aid, at)) = guard.as_ref() {
            if Utc::now().timestamp_millis() - *at < AID_TTL_MS && !aid.is_empty() {
                return Ok(aid.clone());
            }
        }
    }
    let browser = format!("http://www.{state}.betmgm.com/en/sports");
    let url = format!(
        "https://www.{state}.betmgm.com/en/api/clientconfig?browserUrl={}",
        pct_encode(&browser)
    );
    let (cfg, _) = bgm_get_json(&url).await?;
    let aid = extract_access_id_from_config(&cfg)
        .ok_or_else(|| "BETMGM_ACCESS_ID_MISSING".to_string())?;
    if let Ok(mut guard) = aid_cache().lock() {
        *guard = Some((aid.clone(), Utc::now().timestamp_millis()));
    }
    Ok(aid)
}

fn invalidate_access_id() {
    if let Ok(mut guard) = aid_cache().lock() {
        *guard = None;
    }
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

fn value_f64(v: Option<&Value>) -> Option<f64> {
    match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().trim_start_matches('+').parse::<f64>().ok(),
        _ => None,
    }
}

fn parse_american_value(v: Option<&Value>) -> Option<i32> {
    match v? {
        Value::Number(n) => {
            let iv = n.as_f64()?;
            if iv.is_finite() && iv.abs() >= 100.0 {
                Some(iv.round() as i32)
            } else {
                None
            }
        }
        Value::String(s) => {
            let t = s.trim().replace('\u{2212}', "-");
            let t = t.strip_prefix('+').unwrap_or(&t);
            let iv = t.parse::<f64>().ok()?;
            if iv.is_finite() && iv.abs() >= 100.0 {
                Some(iv.round() as i32)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn american_to_decimal(a: i32) -> f64 {
    if a > 0 {
        1.0 + a as f64 / 100.0
    } else {
        1.0 + 100.0 / (a.abs() as f64)
    }
}

fn numeric_tokens(s: &str) -> Vec<f64> {
    let mut out = Vec::new();
    for tok in s.split_whitespace() {
        let t = tok.trim_matches(|c: char| !(c.is_ascii_digit() || c == '.' || c == '+' || c == '-'));
        let t2 = t.trim_end_matches(|c: char| !c.is_ascii_digit());
        if t2.is_empty() || t2 == "-" || t2 == "+" || t2 == "." {
            continue;
        }
        if let Ok(v) = t2.parse::<f64>() {
            if v.is_finite() {
                out.push(v);
            }
        }
    }
    out
}

fn trailing_signed_number(s: &str) -> Option<f64> {
    let last = s.split_whitespace().last()?;
    if !last.chars().any(|c| c.is_ascii_digit()) {
        return None;
    }
    let ok_token = last
        .chars()
        .all(|c| c.is_ascii_digit() || matches!(c, '.' | '+' | '-'));
    if !ok_token {
        return None;
    }
    last.parse::<f64>().ok()
}

fn om_param_f64(om: &Value, keys: &[&str]) -> Option<f64> {
    for p in arr(om, "parameters") {
        let key = p.get("key").and_then(Value::as_str).unwrap_or("");
        if keys.iter().any(|k| k.eq_ignore_ascii_case(key)) {
            if let Some(v) = value_f64(p.get("value")) {
                return Some(v);
            }
        }
    }
    for k in keys {
        if let Some(v) = value_f64(om.get(*k)) {
            return Some(v);
        }
    }
    None
}

fn extract_handicap(family: &str, option_name: &str, om: &Value) -> Option<f64> {
    if !matches!(family, "spread" | "alt_spread" | "total" | "alt_total" | "team_total") {
        return None;
    }
    if matches!(family, "spread" | "alt_spread") {
        if let Some(v) = trailing_signed_number(option_name) {
            return Some(v);
        }
        return om_param_f64(om, &["DecimalHandicap", "Handicap"]);
    }
    // Totals: option name "Over 39" / "Under 38.5"; fallback to OM DecimalValue / attr.
    let toks = numeric_tokens(option_name);
    if let Some(v) = toks.last().copied() {
        return Some(v);
    }
    om_param_f64(om, &["DecimalValue", "attr"])
}

fn normalize_class_market_name(mname: &str) -> String {
    let l = mname.trim().to_ascii_lowercase();
    if l == "totals" || l == "total" {
        return "Total".to_string();
    }
    if l == "money line" || l == "2way winner" || l == "2 way winner" {
        return "Moneyline".to_string();
    }
    if l.contains("result 1x2") || l == "1x2" || l.contains("three way") || l.contains("3 way") || l.contains("3-way") {
        if l.contains("handicap") || l.contains("spread") {
            return format!("{mname} Handicap");
        }
        return "Moneyline 3-way".to_string();
    }
    mname.to_string()
}

fn refine_betmgm_family(fam: String, market_name: &str) -> String {
    if !fam.starts_with("book_raw_") {
        return fam;
    }
    let l = market_name.to_ascii_lowercase();
    let rules: &[(&str, &[&str])] = &[
        ("rush_rec_yards", &["rushing and receiving", "rush + rec", "rushing + receiving"]),
        ("passing_yards", &["passing yard", "pass yards", "to throw"]),
        ("passing_tds", &["passing touchdown", "passing td"]),
        ("rushing_yards", &["rushing yard", "rush yards"]),
        ("receiving_yards", &["receiving yard", "rec yards"]),
        ("receptions", &["reception", "catches"]),
        ("first_td_scorer", &["first td scorer", "first touchdown scorer", "first home team td", "first away team td"]),
        ("anytime_td", &["anytime td", "anytime touchdown", "to score", "td scorer", "touchdown scorer"]),
        ("threes_made", &["three pointers", "three-pointer", "3-point", "3 pointers", "threes"]),
        ("rebounds", &["rebound"]),
        ("assists", &["assist"]),
        ("shots_on_goal", &["shots on goal", "shots on target", "player shots"]),
        ("goalie_saves", &["goalie saves", "saves"]),
        ("strikeouts", &["strikeout"]),
        ("total_bases", &["total bases"]),
        ("hits", &["to record a hit", "player hits"]),
    ];
    for (name, keys) in rules {
        if keys.iter().any(|k| l.contains(k)) {
            return format!("prop_{name}");
        }
    }
    if l.ends_with(" points") || l.contains(" player points") || l.contains("points over") {
        let forbidden = ["race to", "both teams", "moneyline", "winning", "total", "over/under", "over ", "under ", "team"];
        if !forbidden.iter().any(|k| l.contains(k)) {
            return "prop_points".to_string();
        }
    }
    fam
}

fn strip_line_suffix(label: &str) -> String {
    let mut parts: Vec<&str> = label.split_whitespace().collect();
    while parts.len() > 1 {
        let last = parts.last().copied().unwrap_or("");
        if trailing_signed_number(last).is_some() {
            parts.pop();
        } else {
            break;
        }
    }
    parts.join(" ")
}

fn extract_prop_subject(market_name: &str) -> Option<String> {
    let l = market_name.to_ascii_lowercase();
    let markers = [
        " to throw ",
        " to record ",
        " to score ",
        " to have ",
        " to make ",
        " to total ",
        " passing ",
        " passing yards",
        " rushing ",
        " rushing yards",
        " receiving ",
        " receiving yards",
        " receptions",
        " points",
        " rebounds",
        " assists",
        " three pointers",
        " threes",
        " shots ",
        " saves",
        " strikeouts",
        " total bases",
        " hits",
        " goals",
    ];
    let mut best: Option<usize> = None;
    for m in markers {
        if let Some(i) = l.find(m) {
            best = Some(match best {
                Some(b) => b.min(i),
                None => i,
            });
        }
    }
    let cut = best?;
    let prefix = market_name[..cut].trim();
    if prefix.is_empty() || prefix.len() > 60 {
        return None;
    }
    let n = norm_text(prefix);
    if n.is_empty() {
        None
    } else {
        Some(n)
    }
}

struct BgmEventInfo {
    id: String,
    name: String,
    away: String,
    home: String,
    start_iso: String,
    is_live: bool,
    participants_by_id: HashMap<String, String>,
}

fn parse_fixture_info(fixture: &Value, comp: &BgmComp) -> Option<BgmEventInfo> {
    let id = ident_field(fixture, "id");
    if id.is_empty() {
        return None;
    }
    let name = fixture
        .pointer("/name/value")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let start_iso = fixture
        .get("startDate")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let stage = fixture
        .get("stage")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_uppercase();
    let is_live = stage.contains("LIVE") || stage.contains("INPLAY") || stage.contains("IN_PLAY");
    let mut away = String::new();
    let mut home = String::new();
    let mut participants_by_id: HashMap<String, String> = HashMap::new();
    for p in arr(fixture, "participants") {
        let nm = p.pointer("/name/value").and_then(Value::as_str).unwrap_or("").trim();
        if nm.is_empty() {
            continue;
        }
        let pid = ident_field(p, "id");
        if !pid.is_empty() {
            participants_by_id.insert(pid, nm.to_string());
        }
        let role = p
            .pointer("/properties/type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_uppercase();
        if role == "HOMETEAM" || role == "HOME" {
            if home.is_empty() {
                home = nm.to_string();
            }
        } else if role == "AWAYTEAM" || role == "AWAY" {
            if away.is_empty() {
                away = nm.to_string();
            }
        }
    }
    if away.is_empty() || home.is_empty() {
        let (a, h) = split_matchup(&name);
        if away.is_empty() {
            away = a;
        }
        if home.is_empty() {
            home = h;
        }
    }
    let _ = comp;
    Some(BgmEventInfo {
        id,
        name,
        away,
        home,
        start_iso,
        is_live,
        participants_by_id,
    })
}

fn subject_for(
    family: &str,
    option_name: &str,
    market_name: &str,
    ev: &BgmEventInfo,
    opt: &Value,
) -> String {
    if matches!(family, "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
        if option_name.eq_ignore_ascii_case("draw") || option_name.eq_ignore_ascii_case("tie") {
            return "draw".to_string();
        }
        let pid = opt
            .pointer("/parameters/fixtureParticipant")
            .map(|v| match v {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.clone(),
                _ => String::new(),
            })
            .unwrap_or_default();
        if !pid.is_empty() {
            if let Some(team) = ev.participants_by_id.get(&pid) {
                return norm_team(team);
            }
        }
        let clean = strip_line_suffix(option_name);
        return norm_team(&clean);
    }
    if matches!(family, "total" | "alt_total") {
        return "game".to_string();
    }
    if family == "team_total" {
        let l = market_name.to_ascii_lowercase();
        for team in [&ev.away, &ev.home] {
            if !team.is_empty() && l.contains(&team.to_ascii_lowercase()) {
                return norm_team(team);
            }
        }
        if let Some((prefix, _)) = market_name.split_once(':') {
            let t = prefix.trim();
            if !t.is_empty() {
                return norm_team(t);
            }
        }
        return "game".to_string();
    }
    if family.starts_with("prop_") {
        if let Some(player) = extract_prop_subject(market_name) {
            return player;
        }
        if option_name.eq_ignore_ascii_case("over") || option_name.eq_ignore_ascii_case("under")
            || option_name.eq_ignore_ascii_case("yes") || option_name.eq_ignore_ascii_case("no")
        {
            return norm_text(market_name);
        }
        return norm_text(option_name);
    }
    norm_text(option_name)
}

fn parse_fixture_offers(
    fixture: &Value,
    comp: &BgmComp,
    observed_ms: i64,
) -> Vec<CanonicalOffer> {
    if fixture
        .get("isOpenForBetting")
        .and_then(Value::as_bool)
        .map(|v| !v)
        .unwrap_or(false)
    {
        return Vec::new();
    }
    let Some(ev) = parse_fixture_info(fixture, comp) else {
        return Vec::new();
    };
    let ev_key = canonical_event_key(comp.sport, &ev.away, &ev.home, &ev.start_iso);
    let mut out = Vec::new();
    for om in arr(fixture, "optionMarkets") {
        let mid = ident_field(om, "id");
        if mid.is_empty() {
            continue;
        }
        let mstatus = om.get("status").and_then(Value::as_str).unwrap_or("Visible");
        if !mstatus.eq_ignore_ascii_case("Visible") && !mstatus.eq_ignore_ascii_case("Active") {
            continue;
        }
        let mname = om
            .pointer("/name/value")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if mname.is_empty() {
            continue;
        }
        let class_name = normalize_class_market_name(&mname);
        let (base_fam, period) = classify_market_family(&class_name, &class_name);
        let family = refine_betmgm_family(base_fam, &mname);
        let rule = if family == "moneyline_3way" {
            "3way_reg"
        } else if comp.sport == "soccer"
            && matches!(
                family.as_str(),
                "moneyline" | "spread" | "total" | "alt_spread" | "alt_total"
            )
        {
            "reg_90m"
        } else {
            "incl_ot"
        };
        for opt in arr(om, "options") {
            let sid = ident_field(opt, "id");
            if sid.is_empty() {
                continue;
            }
            let ostatus = opt.get("status").and_then(Value::as_str).unwrap_or("Visible");
            if !ostatus.eq_ignore_ascii_case("Visible") && !ostatus.eq_ignore_ascii_case("Active") {
                continue;
            }
            let oname = opt
                .pointer("/name/value")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if oname.is_empty() {
                continue;
            }
            let american = parse_american_value(opt.pointer("/price/americanOdds"));
            let mut dec = value_f64(opt.pointer("/price/odds")).unwrap_or(0.0);
            if !dec.is_finite() || dec <= 1.0001 {
                if let Some(a) = american {
                    dec = american_to_decimal(a);
                }
            }
            if !dec.is_finite() || dec <= 1.0001 {
                continue;
            }
            let american = american.or_else(|| decimal_to_american(dec));
            let handicap = extract_handicap(&family, &oname, om);
            let subject = subject_for(&family, &oname, &mname, &ev, opt);
            let stat_family = family.strip_prefix("prop_").unwrap_or(family.as_str());
            let has_digit = oname.chars().any(|c| c.is_ascii_digit());
            let pred_in = if family.starts_with("prop_") && !has_digit {
                format!("{oname} {mname}")
            } else {
                oname.clone()
            };
            let (canonical_predicate, equiv_mode) =
                parse_discrete_predicate(stat_family, &pred_in, handicap);
            out.push(CanonicalOffer {
                book: "betmgm".to_string(),
                sport: norm_sport(comp.sport),
                league: comp.league.to_string(),
                event_id_raw: ev.id.clone(),
                event_name: ev.name.clone(),
                away_team: ev.away.clone(),
                home_team: ev.home.clone(),
                start_time_utc: ev.start_iso.clone(),
                is_live: ev.is_live,
                market_id_raw: mid.clone(),
                raw_market_type: class_name.clone(),
                raw_market_name: mname.clone(),
                canonical_event_key: ev_key.clone(),
                canonical_market_family: family.clone(),
                period: period.clone(),
                subject,
                canonical_predicate,
                equiv_mode,
                settlement_rule: rule.to_string(),
                selection_id_raw: sid,
                selection_raw: oname,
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

fn fixtures_url(
    state: &str,
    aid: &str,
    comp: &BgmComp,
    mapping: &str,
) -> String {
    format!(
        "https://sports.{state}.betmgm.com/cds-api/bettingoffer/fixtures?x-bwin-accessid={}&lang=en-us&country=US&userCountry=US&offerMapping={}&sportIds={}&competitionIds={}&fixtureTypes=Standard&sortBy=StartDate&offerCategories=Gridable",
        pct_encode(aid),
        mapping,
        comp.sport_id,
        comp.competition_id
    )
}

fn deep_comp_selection() -> Vec<&'static BgmComp> {
    let raw = std::env::var("BETMGM_DEEP_COMPS").unwrap_or_else(|_| DEFAULT_DEEP_KEYS.to_string());
    let keys: HashSet<String> = raw
        .split(',')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    BGM_COMPS
        .iter()
        .filter(|c| keys.contains(c.key))
        .collect()
}

fn build_result(
    engine: &str,
    t0: Instant,
    offers: Vec<CanonicalOffer>,
    http_requests: usize,
    raw_bytes: usize,
    errors: usize,
    captured_events: usize,
) -> BookCycleResult {
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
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
            book: "betmgm".to_string(),
            engine: engine.to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: Some(captured_events),
            captured_events,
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

/// Tier-0 fast board lane: Filtered CDS fixtures across all target competitions.
pub async fn scrape_betmgm_board(_client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let selected: Vec<&'static BgmComp> = BGM_COMPS.iter().collect();
    let (indexed, raw_bytes, errors) = fetch_comp_docs_indexed(&selected, "Filtered").await;
    let mut dedup: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut captured_events: HashSet<String> = HashSet::new();
    for (idx, res) in indexed {
        let comp = selected[idx];
        match res {
            Ok((doc, _bytes)) => {
                for fx in arr(&doc, "fixtures") {
                    if let Some(info) = parse_fixture_info(fx, comp) {
                        let offers = parse_fixture_offers(fx, comp, observed_ms);
                        if !offers.is_empty() {
                            captured_events.insert(info.id);
                        }
                        for o in offers {
                            dedup.insert(
                                format!("{}|{}|{}", o.event_id_raw, o.market_id_raw, o.selection_id_raw),
                                o,
                            );
                        }
                    }
                }
            }
            Err(_) => {}
        }
    }
    build_result(
        "betmgm_direct_cds_chrome137_tier0",
        t0,
        dedup.into_values().collect(),
        selected.len() + 1,
        raw_bytes,
        errors,
        captured_events.len(),
    )
}

async fn fetch_comp_docs_indexed(
    selected: &[&'static BgmComp],
    mapping: &'static str,
) -> (Vec<(usize, Result<(Value, usize), String>)>, usize, usize) {
    let state = bgm_state();
    let mut aid = match discover_access_id(&state).await {
        Ok(a) => a,
        Err(e) => {
            return (
                (0..selected.len()).map(|i| (i, Err(e.clone()))).collect(),
                0,
                1,
            )
        }
    };
    let mut refreshed = false;
    loop {
        let aid_owned = aid.clone();
        let state_owned = state.clone();
        let results: Vec<(usize, Result<(Value, usize), String>)> =
            stream::iter(0..selected.len())
                .map(move |idx| {
                    let comp = selected[idx];
                    let aid2 = aid_owned.clone();
                    let st = state_owned.clone();
                    async move {
                        let url = fixtures_url(&st, &aid2, comp, mapping);
                        (idx, bgm_get_json(&url).await)
                    }
                })
                .buffer_unordered(if mapping == "All" { 2 } else { 6 })
                .collect()
                .await;
        let ok_count = results.iter().filter(|(_, r)| r.is_ok()).count();
        let mut raw_bytes = 0usize;
        for (_, r) in &results {
            if let Ok((_, bytes)) = r {
                raw_bytes += *bytes;
            }
        }
        let hard_errors = results
            .iter()
            .filter(|(_, r)| matches!(r, Err(e) if !e.contains("HTTP_404") && !e.contains("HTTP_410")))
            .count();
        if ok_count > 0 || refreshed {
            let mut by_idx = results;
            by_idx.sort_by_key(|(i, _)| *i);
            return (by_idx, raw_bytes, hard_errors);
        }
        refreshed = true;
        invalidate_access_id();
        match discover_access_id(&state).await {
            Ok(a2) if a2 != aid => {
                aid = a2;
                continue;
            }
            _ => {
                let mut by_idx = results;
                by_idx.sort_by_key(|(i, _)| *i);
                return (by_idx, raw_bytes, hard_errors.max(1));
            }
        }
    }
}

/// Deep lane: `offerMapping=All` for the selected competitions (props, alts, game props).
pub async fn scrape_betmgm_deep(_client: &Client, _max_events: usize) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();
    let selected = deep_comp_selection();
    if selected.is_empty() {
        return build_result(
            "betmgm_direct_cds_chrome137_deep",
            t0,
            Vec::new(),
            0,
            0,
            0,
            0,
        );
    }
    let (indexed, raw_bytes, errors) = fetch_comp_docs_indexed(&selected, "All").await;
    let mut dedup: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut captured_events: HashSet<String> = HashSet::new();
    for (idx, res) in indexed {
        let comp = selected[idx];
        match res {
            Ok((doc, _bytes)) => {
                for fx in arr(&doc, "fixtures") {
                    let offers = parse_fixture_offers(fx, comp, observed_ms);
                    if !offers.is_empty() {
                        if let Some(info) = parse_fixture_info(fx, comp) {
                            captured_events.insert(info.id);
                        }
                        for o in offers {
                            dedup.insert(
                                format!("{}|{}|{}", o.event_id_raw, o.market_id_raw, o.selection_id_raw),
                                o,
                            );
                        }
                    }
                }
            }
            Err(_) => {}
        }
    }
    build_result(
        "betmgm_direct_cds_chrome137_deep",
        t0,
        dedup.into_values().collect(),
        selected.len() + 1,
        raw_bytes,
        errors,
        captured_events.len(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_comp() -> BgmComp {
        BgmComp { key: "nfl", sport_id: "11", competition_id: "35", sport: "football", league: "NFL" }
    }

    #[test]
    fn test_betmgm_extracts_access_id_from_public_clientconfig() {
        let cfg = json!({
            "msPreloader": {
                "groupingUrl": "https://www.az.betmgm.com/cds-api/offer-grouping/grid-view/all?x-bwin-accessid=ABC123xyz&lang=en-us&country=US&usercountry=US"
            }
        });
        assert_eq!(extract_access_id_from_config(&cfg), Some("ABC123xyz".to_string()));
        assert_eq!(extract_access_id_from_config(&json!({})), None);
    }

    #[test]
    fn test_betmgm_parses_board_fixture_with_native_ids_signed_handicaps_and_suspensions() {
        let comp = test_comp();
        let fixture = json!({
            "id": "6:44106",
            "name": {"value": "Seattle Seahawks @ Philadelphia Eagles"},
            "startDate": "2026-12-19T22:00:00.000Z",
            "stage": "PreMatch",
            "isOpenForBetting": true,
            "participants": [
                {"id": 731841, "name": {"value": "Philadelphia Eagles"}, "properties": {"type": "HomeTeam"}},
                {"id": 731842, "name": {"value": "Seattle Seahawks"}, "properties": {"type": "AwayTeam"}}
            ],
            "optionMarkets": [
                {"id": 5037249, "name": {"value": "Spread"}, "status": "Visible", "parameters": [{"key": "DecimalHandicap", "value": "11.5"}],
                 "options": [
                    {"id": 8515599, "status": "Visible", "name": {"value": "Seattle Seahawks -11.5"}, "price": {"odds": 1.93, "americanOdds": -108}, "parameters": {"fixtureParticipant": 731842}},
                    {"id": 8515600, "status": "Visible", "name": {"value": "Philadelphia Eagles +11.5"}, "price": {"odds": 1.9, "americanOdds": -110}, "parameters": {"fixtureParticipant": 731841}}
                 ]},
                {"id": 5025983, "name": {"value": "Totals"}, "status": "Visible", "parameters": [{"key": "DecimalValue", "value": "39"}],
                 "options": [
                    {"id": 8487069, "status": "Visible", "name": {"value": "Over 39"}, "price": {"odds": 1.93, "americanOdds": -108}},
                    {"id": 8487070, "status": "Visible", "name": {"value": "Under 39"}, "price": {"odds": 1.9, "americanOdds": -110}}
                 ]},
                {"id": 3475537, "name": {"value": "Moneyline"}, "status": "Visible",
                 "options": [
                    {"id": 5447011, "status": "Visible", "name": {"value": "Seattle Seahawks"}, "price": {"odds": 1.15, "americanOdds": -650}, "parameters": {"fixtureParticipant": 731842}},
                    {"id": 5447012, "status": "Suspended", "name": {"value": "Philadelphia Eagles"}, "price": {"odds": 6.0, "americanOdds": 500}}
                 ]},
                {"id": 9000001, "name": {"value": "Moneyline 1st Half"}, "status": "Suspended",
                 "options": [{"id": 9000002, "status": "Visible", "name": {"value": "Seattle Seahawks"}, "price": {"odds": 1.5, "americanOdds": 150}}]}
            ]
        });
        let offers = parse_fixture_offers(&fixture, &comp, 1797500000000);
        assert_eq!(offers.len(), 5);
        assert!(offers.iter().all(|o| o.book == "betmgm" && o.event_id_raw == "6:44106"));
        assert!(offers.iter().all(|o| o.away_team == "Seattle Seahawks" && o.home_team == "Philadelphia Eagles"));
        let sp = offers.iter().find(|o| o.selection_id_raw == "8515599").expect("spread");
        assert_eq!(sp.market_id_raw, "5037249");
        assert_eq!(sp.canonical_market_family, "spread");
        assert_eq!(sp.handicap, Some(-11.5));
        assert_eq!(sp.subject, "seattle seahawks");
        assert_eq!(sp.canonical_predicate, "HCP:-11.5");
        assert_eq!(sp.price_american, Some(-108));
        let tot = offers.iter().find(|o| o.selection_id_raw == "8487069").expect("total");
        assert_eq!(tot.canonical_market_family, "total");
        assert_eq!(tot.handicap, Some(39.0));
        assert_eq!(tot.subject, "game");
        assert_eq!(tot.canonical_predicate, "GT:39:push");
        let ml = offers.iter().find(|o| o.selection_id_raw == "5447011").expect("ml");
        assert_eq!(ml.canonical_market_family, "moneyline");
        assert_eq!(ml.subject, "seattle seahawks");
        // suspended option and suspended market both dropped
        assert!(offers.iter().all(|o| o.selection_id_raw != "5447012" && o.market_id_raw != "9000001"));
    }

    #[test]
    fn test_betmgm_parses_deep_player_prop_and_soccer_three_way() {
        let nfl = test_comp();
        let fixture = json!({
            "id": "6:44106",
            "name": {"value": "Seattle Seahawks @ Philadelphia Eagles"},
            "startDate": "2026-12-19T3:00:00.000Z",
            "stage": "PreMatch",
            "isOpenForBetting": true,
            "participants": [
                {"id": 731841, "name": {"value": "Philadelphia Eagles"}, "properties": {"type": "HomeTeam"}},
                {"id": 731842, "name": {"value": "Seattle Seahawks"}, "properties": {"type": "AwayTeam"}}
            ],
            "optionMarkets": [
                {"id": 6000001, "name": {"value": "Sam Darnold to throw 250+ passing yards"}, "status": "Visible",
                 "options": [
                    {"id": 7000001, "status": "Visible", "name": {"value": "Yes"}, "price": {"odds": 2.1, "americanOdds": 110}},
                    {"id": 7000002, "status": "Visible", "name": {"value": "No"}, "price": {"odds": 1.7, "americanOdds": -143}}
                 ]}
            ]
        });
        let offers = parse_fixture_offers(&fixture, &nfl, 1797500000000);
        assert_eq!(offers.len(), 2);
        let yes = offers.iter().find(|o| o.selection_id_raw == "7000001").expect("yes");
        assert_eq!(yes.market_id_raw, "6000001");
        assert_eq!(yes.canonical_market_family, "prop_passing_yards");
        assert_eq!(yes.subject, "sam darnold");
        assert_eq!(yes.selection_raw, "Yes");

        let epl = BgmComp { key: "epl", sport_id: "4", competition_id: "102841", sport: "soccer", league: "EPL" };
        let soccer = json!({
            "id": "5:12345",
            "name": {"value": "Newcastle United @ Brentford"},
            "startDate": "2026-12-19T12:30:00.000Z",
            "stage": "PreMatch",
            "isOpenForBetting": true,
            "participants": [
                {"id": 1, "name": {"value": "Brentford"}, "properties": {"type": "HomeTeam"}},
                {"id": 2, "name": {"value": "Newcastle United"}, "properties": {"type": "AwayTeam"}}
            ],
            "optionMarkets": [
                {"id": 8000001, "name": {"value": "Result 1X2"}, "status": "Visible",
                 "options": [
                    {"id": 8100001, "status": "Visible", "name": {"value": "Brentford"}, "price": {"odds": 1.95, "americanOdds": -105}, "parameters": {"fixtureParticipant": 1}},
                    {"id": 8100002, "status": "Visible", "name": {"value": "Draw"}, "price": {"odds": 3.85, "americanOdds": 285}},
                    {"id": 8100003, "status": "Visible", "name": {"value": "Newcastle United"}, "price": {"odds": 3.6, "americanOdds": 260}, "parameters": {"fixtureParticipant": 2}}
                 ]}
            ]
        });
        let so = parse_fixture_offers(&soccer, &epl, 1797500000000);
        assert_eq!(so.len(), 3);
        assert!(so.iter().all(|o| o.canonical_market_family == "moneyline_3way" && o.settlement_rule == "3way_reg"));
        let draw = so.iter().find(|o| o.selection_raw == "Draw").expect("draw");
        assert_eq!(draw.subject, "draw");
        let home = so.iter().find(|o| o.selection_id_raw == "8100001").expect("home");
        assert_eq!(home.subject, "brentford");
        assert_eq!(home.handicap, None);
    }
}
