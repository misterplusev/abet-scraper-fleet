//! Shared-Oddsmaker Async HTTP/2 Rust Engine: KAMBI (1 Module -> BetRivers, Unibet, BetParx, Paf, etc.!).
//!
//! Includes OC-W6-3 Masked-HTTP-200 Geo-Block Guard: rejects Kambi responses whose
//! body contains "403 - Not Available" or HTML instead of JSON BEFORE decoding.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::kambi_gate::{kambi_gate, Lane};
use crate::engines::{note_error, short_reqwest_err, BookCycleResult, BookTelemetry};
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

/// One paced Kambi GET. A 429/503 pauses every Kambi request in the process (see `kambi_gate`); it is not
/// retried here, because retrying a rate limit skin by skin is what kept it tripped.
async fn kambi_get_json(client: &Client, url: &str, lane: Lane) -> Result<(usize, KambiBody), String> {
    let gate = kambi_gate();
    gate.acquire(lane).await?;
    let resp = client.get(url).send().await.map_err(short_reqwest_err)?;
    let status = resp.status().as_u16();
    if status == 429 || status == 503 {
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        gate.on_block(status, retry_after);
        return Err(format!("HTTP {status}"));
    }
    let bytes = resp.bytes().await.map_err(short_reqwest_err)?;
    if !(200..300).contains(&status) {
        // group.json can answer 410 with the full sport list in the body; that content is used as sent.
        let usable = status == 410 && serde_json::from_slice::<Value>(&bytes).map_or(false, |v| v.pointer("/group/groups").is_some());
        if !usable {
            let head: String = String::from_utf8_lossy(&bytes[..bytes.len().min(300)]).split_whitespace().collect::<Vec<_>>().join(" ");
            let reply = format!("{} bytes: {head}", bytes.len());
            if matches!(status, 401 | 403 | 410) {
                gate.on_refused(status, &reply);
            }
            return Err(format!("HTTP {status} ({reply})"));
        }
    }
    gate.on_ok();
    if is_masked_kambi_403(&bytes) {
        return Ok((bytes.len(), KambiBody::GeoBlocked));
    }
    let val = serde_json::from_slice::<Value>(&bytes).map_err(|e| format!("json: {e}"))?;
    Ok((bytes.len(), KambiBody::Json(val)))
}

enum KambiBody {
    Json(Value),
    GeoBlocked,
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

/// Sports refreshed on every cycle. The other ~22 (darts, cricket, winter sports, ...) are refreshed on
/// `KambiPlan::tail_s`, or on `live_s` while they have a live event.
const KAMBI_MAJOR_SPORTS: &[&str] =
    &["american_football", "basketball", "ice_hockey", "baseball", "football", "tennis", "ufc_mma"];

/// `termKey`s that group.json lists (2026-12-18), for when the list itself is unavailable.
const KAMBI_KNOWN_SPORTS: &[&str] = &[
    "american_football", "basketball", "ice_hockey", "baseball", "football", "tennis", "ufc_mma", "golf", "boxing",
    "cricket", "darts", "esports", "handball", "rugby_league", "rugby_union", "snooker", "table_tennis", "volleyball",
    "winter_sports", "floorball", "lacrosse", "australian_rules", "cycling", "formula_1", "motorsports",
];

/// US skins that get the fast lane.
pub fn kambi_lane(book: &str) -> Lane {
    if matches!(book, "betrivers_az" | "betrivers_pa" | "ballybet") {
        Lane::Priority
    } else {
        Lane::Secondary
    }
}

/// How often each part of a skin's board is re-fetched (seconds; 0 = every cycle).
#[derive(Debug, Clone, Copy)]
pub struct KambiPlan {
    pub groups_s: u64,
    pub tail_s: u64,
    pub live_s: u64,
    pub futures_s: u64,
    pub deep_s: u64,
}

impl KambiPlan {
    pub const FULL: KambiPlan = KambiPlan { groups_s: 0, tail_s: 0, live_s: 0, futures_s: 0, deep_s: 0 };
    const PRIORITY: KambiPlan = KambiPlan { groups_s: 600, tail_s: 180, live_s: 25, futures_s: 900, deep_s: 45 };
    const SECONDARY: KambiPlan = KambiPlan { groups_s: 1800, tail_s: 600, live_s: 0, futures_s: 1800, deep_s: 240 };

    pub fn for_book(book: &str) -> KambiPlan {
        match kambi_lane(book) {
            Lane::Priority => Self::PRIORITY,
            Lane::Secondary => Self::SECONDARY,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegKind {
    Major,
    Tail,
    Futures,
    Deep,
}

/// One independently refreshed slice of a skin's board, with the offers of its last good fetch.
#[derive(Debug)]
struct Segment {
    kind: SegKind,
    term: String,
    name: String,
    fetched: Option<Instant>,
    live: bool,
    offers: Vec<CanonicalOffer>,
}

impl Segment {
    fn new(kind: SegKind, term: &str, name: &str) -> Self {
        Segment { kind, term: term.to_string(), name: name.to_string(), fetched: None, live: false, offers: Vec::new() }
    }

    fn is_due(&self, plan: &KambiPlan, now: Instant) -> bool {
        let Some(at) = self.fetched else { return true };
        let every = match self.kind {
            SegKind::Major => 0,
            SegKind::Tail if self.live => plan.live_s,
            SegKind::Tail => plan.tail_s,
            SegKind::Futures => plan.futures_s,
            SegKind::Deep => plan.deep_s,
        };
        // 0.8x..1.2x per segment, so slices first fetched together do not all come due together.
        let spread = 0.8 + 0.4 * (fnv32(&self.term) % 1000) as f64 / 1000.0;
        now.duration_since(at).as_secs_f64() >= every as f64 * spread
    }

    /// Past this age a price is dropped rather than shown as current, and the cycle counts an error.
    fn is_expired(&self, now: Instant) -> bool {
        let max_s = match (self.live, self.kind) {
            (true, _) => 180,
            (false, SegKind::Futures) => 3_600,
            (false, _) => 900,
        };
        self.fetched.map_or(false, |at| now.duration_since(at).as_secs() > max_s)
    }
}

fn fnv32(s: &str) -> u32 {
    s.bytes().fold(0x811c9dc5u32, |h, b| (h ^ b as u32).wrapping_mul(0x01000193))
}

/// Per-skin memory between cycles.
#[derive(Debug, Default)]
pub struct KambiSkinState {
    groups_at: Option<Instant>,
    segs: BTreeMap<String, Segment>,
}

impl KambiSkinState {
    /// Adds new sports and drops sports Kambi no longer lists.
    fn set_sports(&mut self, sports: &[(String, String)]) {
        let keep: HashSet<String> = sports.iter().map(|(t, _)| format!("s:{t}")).collect();
        self.segs.retain(|k, _| !k.starts_with("s:") || keep.contains(k));
        for (term, name) in sports {
            let kind = if KAMBI_MAJOR_SPORTS.contains(&term.as_str()) { SegKind::Major } else { SegKind::Tail };
            self.segs.entry(format!("s:{term}")).or_insert_with(|| Segment::new(kind, term, name));
        }
    }

    fn set_deep(&mut self, events: &[(String, String)]) {
        let keep: HashSet<String> = events.iter().map(|(id, _)| format!("z:{id}")).collect();
        self.segs.retain(|k, _| !k.starts_with("z:") || keep.contains(k));
        for (id, sport) in events {
            self.segs.entry(format!("z:{id}")).or_insert_with(|| Segment::new(SegKind::Deep, id, sport));
        }
    }

    fn due(&self, prefix: &str, plan: &KambiPlan, now: Instant) -> Vec<(String, SegKind, String, String)> {
        self.segs
            .iter()
            .filter(|(k, s)| k.starts_with(prefix) && s.is_due(plan, now))
            .map(|(k, s)| (k.clone(), s.kind, s.term.clone(), s.name.clone()))
            .collect()
    }
}

/// Top NFL/NBA first, then NHL/NCAA events, for the all-market event pages.
fn deep_targets(state: &KambiSkinState, max_events: usize) -> Vec<(String, String)> {
    let mut prio: Vec<(u8, String, String)> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for (key, seg) in &state.segs {
        if !key.starts_with("s:") {
            continue;
        }
        for o in &seg.offers {
            if o.event_id_raw.is_empty() || !seen.insert(o.event_id_raw.as_str()) {
                continue;
            }
            let lg = o.league.to_ascii_uppercase();
            let p = if lg.contains("NFL") || lg.contains("NBA") {
                0
            } else if lg.contains("NHL") || lg.contains("NCAAB") || lg.contains("NCAAF") {
                1
            } else {
                continue;
            };
            prio.push((p, o.event_id_raw.clone(), o.sport.clone()));
        }
    }
    prio.sort();
    prio.into_iter().take(max_events).map(|(_, id, sp)| (id, sp)).collect()
}

pub async fn scrape_kambi_skin(
    client: &Client,
    skin: &KambiSkin,
    max_deep_events: usize,
    plan: &KambiPlan,
    state: &mut KambiSkinState,
) -> BookCycleResult {
    let t0 = Instant::now();
    let lane = kambi_lane(skin.book_name);
    let base = format!("https://{}/offering/v2018/{}", skin.host, skin.skin_code);

    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut masked_geo = false;
    let fail = |errors: &mut usize, what: &str, e: &str| {
        *errors += 1;
        if e.starts_with("kambi cooldown") {
            return; // counted, but it must not hide the reply that caused the pause
        }
        note_error(skin.book_name, &format!("{what}: {e}"));
    };

    // Sport list: changes rarely, so a failed refresh keeps the previous one.
    if state.groups_at.map_or(true, |at| at.elapsed().as_secs() >= plan.groups_s) {
        let url = format!("{base}/group.json?lang={}&market={}", skin.lang, skin.market);
        match kambi_get_json(client, &url, lane).await {
            Ok((n, KambiBody::GeoBlocked)) => {
                http_reqs += 1;
                raw_bytes += n;
                masked_geo = true;
                fail(&mut errors, "group.json", "geo-blocked page");
            }
            Ok((n, KambiBody::Json(val))) => {
                http_reqs += 1;
                raw_bytes += n;
                let mut sports: Vec<(String, String)> = Vec::new();
                for g in val.pointer("/group/groups").and_then(|v| v.as_array()).into_iter().flatten() {
                    let term = g.get("termKey").and_then(|v| v.as_str()).unwrap_or("");
                    let name = g.get("englishName").or_else(|| g.get("name")).and_then(|v| v.as_str()).unwrap_or(term);
                    if !term.is_empty() && g.get("eventCount").and_then(|v| v.as_u64()).unwrap_or(0) > 0 {
                        sports.push((term.to_string(), name.to_string()));
                    }
                }
                if sports.is_empty() {
                    fail(&mut errors, "group.json", "no sports listed");
                } else {
                    state.set_sports(&sports);
                    state.groups_at = Some(Instant::now());
                }
            }
            Err(e) => {
                fail(&mut errors, "group.json", &e);
                if state.groups_at.is_none() && state.segs.is_empty() {
                    // No list yet: the sport pages can be read without it. Retried next cycle.
                    let known: Vec<(String, String)> =
                        KAMBI_KNOWN_SPORTS.iter().map(|t| (t.to_string(), t.replace('_', " "))).collect();
                    state.set_sports(&known);
                }
            }
        }
    }
    if max_deep_events > 0 && !state.segs.is_empty() {
        for (term, name) in KAMBI_FUTURES_SPORTS {
            state.segs.entry(format!("f:{term}")).or_insert_with(|| Segment::new(SegKind::Futures, term, name));
        }
    }

    // Sports and futures first; event pages second, because their targets come from the sports.
    let mut tier0_ms = 0.0;
    for pass in 0..2 {
        let now = Instant::now();
        let due = if pass == 0 {
            let mut d = state.due("s:", plan, now);
            d.extend(state.due("f:", plan, now));
            d
        } else {
            if max_deep_events == 0 {
                break;
            }
            let targets = deep_targets(state, max_deep_events);
            state.set_deep(&targets);
            state.due("z:", plan, now)
        };
        let results: Vec<_> = stream::iter(due)
            .map(|(key, kind, term, name)| {
                let (client, base, sk) = (client.clone(), base.clone(), skin.clone());
                async move {
                    let (lang, market) = (sk.lang, sk.market);
                    let url = match kind {
                        SegKind::Major | SegKind::Tail => format!("{base}/listView/{term}/all/all/all/matches.json?lang={lang}&market={market}&useCombined=true&useCombinedLive=true"),
                        SegKind::Futures => format!("{base}/listView/{term}/all/all/all/competitions.json?lang={lang}&market={market}"),
                        SegKind::Deep => format!("{base}/betoffer/event/{term}.json?lang={lang}&market={market}&includeParticipants=true"),
                    };
                    let got = kambi_get_json(&client, &url, lane).await;
                    let observed_ms = Utc::now().timestamp_millis();
                    let parsed = got.map(|(n, body)| {
                        let offs = match body {
                            KambiBody::GeoBlocked => None,
                            KambiBody::Json(val) if kind == SegKind::Deep => Some(
                                match (
                                    val.get("events").and_then(|v| v.as_array()).and_then(|a| a.first()),
                                    val.get("betOffers").and_then(|v| v.as_array()),
                                ) {
                                    (Some(ev), Some(bos)) => parse_kambi_betoffers_for_event(sk.book_name, ev, bos, &name, observed_ms),
                                    _ => Vec::new(),
                                },
                            ),
                            KambiBody::Json(val) => Some(parse_kambi_list_view(sk.book_name, &val, &name, observed_ms)),
                        };
                        (n, offs)
                    });
                    (key, term, parsed)
                }
            })
            .buffer_unordered(3)
            .collect()
            .await;
        for (key, term, parsed) in results {
            match parsed {
                Ok((n, Some(offs))) => {
                    http_reqs += 1;
                    raw_bytes += n;
                    if let Some(seg) = state.segs.get_mut(&key) {
                        seg.live = offs.iter().any(|o| o.is_live);
                        seg.offers = offs;
                        seg.fetched = Some(Instant::now());
                    }
                }
                Ok((n, None)) => {
                    http_reqs += 1;
                    raw_bytes += n;
                    masked_geo = true;
                    fail(&mut errors, &term, "geo-blocked page");
                }
                // A finished event's page is gone: drop its offers, it is not a failure.
                Err(e) if e.starts_with("HTTP 404") && key.starts_with("z:") => {
                    http_reqs += 1;
                    if let Some(seg) = state.segs.get_mut(&key) {
                        seg.offers.clear();
                        seg.fetched = Some(Instant::now());
                    }
                }
                Err(e) => fail(&mut errors, &term, &e),
            }
        }
        if pass == 0 {
            tier0_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;
        }
    }

    // Full board = every slice's last good offers; the newest observation wins where slices overlap.
    let now = Instant::now();
    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    for seg in state.segs.values_mut() {
        if seg.is_expired(now) {
            if !seg.offers.is_empty() {
                seg.offers = Vec::new();
                fail(&mut errors, &seg.term, "expired, offers dropped");
            }
            continue;
        }
        for o in &seg.offers {
            let key = format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap);
            match all_offers.get(&key) {
                Some(have) if have.observed_at_ms >= o.observed_at_ms => {}
                _ => {
                    all_offers.insert(key, o.clone());
                }
            }
        }
    }

    let active_sports: HashSet<String> = all_offers.values().map(|o| o.sport.clone()).collect();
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
    fn segments_refresh_on_their_own_clock_and_expire_instead_of_serving_stale_prices() {
        let plan = KambiPlan::for_book("betrivers_az");
        let t0 = Instant::now();
        let at = |s: u64| t0 + std::time::Duration::from_secs(s);
        let mut st = KambiSkinState::default();
        let sp = |t: &str| (t.to_string(), t.to_string());
        st.set_sports(&[sp("basketball"), sp("darts")]);
        assert_eq!(st.due("s:", &plan, t0).len(), 2);
        for s in st.segs.values_mut() {
            s.fetched = Some(t0);
        }
        // Major sport every cycle; the minor one waits about 180 s, or about 25 s while it is live.
        assert_eq!(st.due("s:", &plan, at(12)).iter().map(|d| d.2.as_str()).collect::<Vec<_>>(), vec!["basketball"]);
        assert_eq!(st.due("s:", &plan, at(217)).len(), 2);
        st.segs.get_mut("s:darts").unwrap().live = true;
        assert_eq!(st.due("s:", &plan, at(31)).len(), 2);
        assert!(!st.segs["s:darts"].is_expired(at(170)));
        assert!(st.segs["s:darts"].is_expired(at(182)));
        assert!(!st.segs["s:basketball"].is_expired(at(890)));
        assert!(st.segs["s:basketball"].is_expired(at(902)));
        // A sport Kambi stops listing goes away; the others keep their state.
        st.set_sports(&[sp("basketball")]);
        assert_eq!(st.segs.len(), 1);
        assert!(st.segs["s:basketball"].fetched.is_some());
    }

    #[test]
    fn only_the_three_us_skins_use_the_priority_lane() {
        let fast: Vec<&str> =
            KAMBI_VERIFIED_SKINS.iter().map(|s| s.book_name).filter(|b| kambi_lane(b) == Lane::Priority).collect();
        assert_eq!(fast, vec!["betrivers_pa", "betrivers_az", "ballybet"]);
    }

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
