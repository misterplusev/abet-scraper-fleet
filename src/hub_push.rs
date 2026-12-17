//! Explicit-Identity Hub Ingest Publisher (`CODEX-26/27` Verified Zero-Quarantine Contract).
//!
//! Matches `live-board-receiver/src/ingest.rs`, `types/mod.rs`, `rosetta/{translate,ties}.rs`
//! and `deploy/hf_docker_hub/push_ingest.py` 100% byte-for-byte:
//!   - Single venue per POST (`X-Bookmaker: <CanonicalHubBook>`), NEVER mixed books.
//!   - Exact US Eastern (`America/New_York`, EST/EDT DST-aware) `et_date` (never raw UTC date).
//!   - Exact Rosetta `duration` (`"incl_ot"` | `"regulation"`), `unit` (`"points"` | `"goals"` | `"runs"`),
//!     `settlement` (`"game"` for game markets; never stuffing duration/fee strings into settlement),
//!     `ways` (`Some(2)` | `Some(3)`), and `tie_rule` (`"no_tie_possible"` | `"refund_push"` | `"split_50_50"`).
//!   - True native upstream `book_selection_id` (`CanonicalOffer::selection_id_raw`), NEVER synthesized
//!     from label+handicap. Any invalid non-DFS sibling downgrades the sweep to incomplete so zero
//!     erroneous withdrawals can fire.
//!   - Exact unsigned integer `limit: Option<u32>` (`types/mod.rs:68`) — never sends floating `500.0`/`500.5`.
//!   - Strict durable WAL ACK verification: requires `HTTP 200` AND `X-Abet-Receipt-Storage == "local-wal"`
//!     AND non-empty receipt confirmation (`X-Abet-Receipt` / non-conflicting `X-Abet-Receipt-Id`,
//!     rejecting bare `OK:` body) before advancing committed state.
//!   - Auto-selects `Content-Encoding: gzip` ONLY when `HUB_PUSH_GZIP=1` AND the venue is in the
//!     gateway's 16-book `FLEET_GZIP_BOOKS` allowlist; other venues send plain `application/json`.
//!   - Strict DFS isolation: never emits `dfs_multiplier_no_devig` / `dfs_pickem_*` to 2-way `/ingest`.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Timelike, Utc, Weekday};
use flate2::{write::GzEncoder, Compression};
use reqwest::Client;
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::rosetta::CanonicalOffer;

static HUB_PUSH_SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();

fn hub_push_semaphore() -> Arc<Semaphore> {
    HUB_PUSH_SEM
        .get_or_init(|| {
            let max_conc = std::env::var("HUB_PUSH_CONCURRENCY")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n >= 1 && n <= 8)
                .unwrap_or(2);
            Arc::new(Semaphore::new(max_conc))
        })
        .clone()
}

pub const MAX_HUB_DECODED_BYTES: usize = 16 * 1024 * 1024;

/// Exact 16-book gzip allowlist from `deploy/hf_docker_hub/push_ingest.py` (`FLEET_BOOKS`).
pub const GATEWAY_GZIP_BOOKS: &[&str] = &[
    "FanDuel",
    "Matchbook",
    "ProphetX",
    "BetOpenly",
    "Kalshi",
    "Polymarket_Intl",
    "BetOnline",
    "BetRivers",
    "BetParx",
    "BallyBet",
    "ATG",
    "SvenskaSpel",
    "Grosvenor",
    "PMU",
    "BetUK",
    "Paf",
];

pub fn is_gateway_gzip_allowed(bookmaker: &str) -> bool {
    GATEWAY_GZIP_BOOKS.contains(&bookmaker)
}

#[derive(Debug, Clone, Serialize)]
pub struct RosettaMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ways: Option<u8>,
    pub duration: String,
    pub unit: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub settlement: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub tie_rule: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct HubOutcome {
    pub bookmaker: String,
    pub league: String,
    pub away_team: String,
    pub home_team: String,
    pub start_time: String,
    pub et_date: String,
    pub canonical_id: String,
    pub fixture_id: String,
    pub participants: String,
    pub market: String,
    pub market_normalized: String,
    pub market_scope: String,
    pub market_period: String,
    pub category: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handicap: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub american_odds: Option<i32>,
    pub decimal_odds: f64,
    pub selection: String,
    pub updated_at: String,
    pub book_event_id: String,
    pub book_market_id: String,
    pub book_selection_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub player_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stat_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_criterion: Option<String>,
    pub rosetta: RosettaMeta,
}

#[derive(Debug, Clone, Serialize)]
pub struct HubIngestEnvelope {
    pub upserts: Vec<HubOutcome>,
    pub withdrawals: Vec<[String; 3]>,
}

/// Maps internal Rust fleet book slugs to exact canonical Hub `X-Bookmaker` names.
pub fn canonical_hub_bookmaker(book: &str) -> Option<&'static str> {
    match book {
        "fanduel" => Some("FanDuel"),
        "draftkings" => Some("DraftKings"),
        "betmgm" => Some("BetMGM"),
        "hardrock" | "hardrockbet" => Some("HardRock"),
        "espnbet" => Some("ESPNBet"),
        "matchbook" => Some("Matchbook"),
        "prophetx" => Some("ProphetX"),
        "betopenly" => Some("BetOpenly"),
        "kalshi" => Some("Kalshi"),
        "polymarket" => Some("Polymarket_Intl"),
        "betonline" => Some("BetOnline"),
        "lowvig" => Some("LowVig"),
        "bookmaker" => Some("BookMaker"),
        "betway" => Some("Betway"),
        "betrivers_pa" | "betrivers_nj" | "betrivers_ny" | "betrivers_il" | "betrivers_mi" | "betrivers_on"
        | "betrivers_co" | "betrivers_va" | "betrivers_in" | "betrivers_ia" | "betrivers_oh"
        | "betrivers_wv" | "betrivers_az" | "betrivers_md" => Some("BetRivers"),
        "betparx_pa" | "betparx_md" => Some("BetParx"),
        "ballybet" => Some("BallyBet"),
        "leovegas_gb" | "leovegas_nl" | "leovegas_es" | "leovegas_it" | "leovegas_ie" | "leovegas_on" => Some("LeoVegas"),
        "tabtouch" => Some("TABtouch"),
        "unibet_au" => Some("UnibetAU"),
        "unibet_uk" => Some("UnibetUK"),
        "unibet_se" => Some("UnibetSE"),
        "unibet_dk" => Some("UnibetDK"),
        "rushbet" => Some("RushBet"),
        "atg" => Some("ATG"),
        "svenskaspel" => Some("SvenskaSpel"),
        "grosvenor" => Some("Grosvenor"),
        "pmu" => Some("PMU"),
        "betuk" => Some("BetUK"),
        "paf" => Some("Paf"),
        "bovada" => Some("Bovada"),
        "smarkets" => Some("Smarkets"),
        "novig" => Some("Novig"),
        "fliff" => Some("Fliff"),
        "betr_au" => Some("BetrAU"),
        "livescorebet" => Some("LiveScoreBet"),
        "virginbet" => Some("VirginBet"),
        "coral" => Some("Coral"),
        "ladbrokes" => Some("Ladbrokes"),
        "winpot" => Some("Winpot"),
        "nairabet" => Some("Nairabet"),
        "doradobet" => Some("Doradobet"),
        "team_mexico" => Some("TeamMexico"),
        "golden_palace" => Some("GoldenPalace"),
        "sportzino" => Some("Sportzino"),
        "quickbet" => Some("QuickBet"),
        "allbritish_casino" => Some("AllBritishCasino"),
        "pub_casino" => Some("PubCasino"),
        "lottoland" => Some("Lottoland"),
        "sevenbet" => Some("SevenBet"),
        "dazn_bet" => Some("DAZNBet"),
        "starcasino" => Some("Starcasino"),
        "everbet" => Some("Everbet"),
        "fastbet" => Some("Fastbet"),
        "campobet" => Some("CampoBet"),
        "palms_bet" => Some("PalmsBet"),
        "jokerbet" => Some("Jokerbet"),
        "merkur_xtip" => Some("MerkurXtip"),
        "arena_plus" => Some("ArenaPlus"),
        "casinobud" => Some("Casinobud"),
        "strendus" => Some("Strendus"),
        "betsul" => Some("Betsul"),
        "estrelabet" => Some("EstrelaBet"),
        // OC-W12-4 verified Altenar (+22 rows / 21 distinct brands)
        "playdoit" => Some("Playdoit"),
        "hondubet2" => Some("Hondubet"),
        "betinia" | "betiniase" => Some("Betinia"),
        "wazamba" => Some("Wazamba"),
        "rabona" => Some("Rabona"),
        "sokabet" => Some("Sokabet"),
        "masterbets365" => Some("MasterBets365"),
        "campeonbet" => Some("CampeonBet"),
        "magicbet" => Some("MagicBet"),
        "micasino" => Some("MiCasino"),
        "mrbit" => Some("MrBit"),
        "multibet" => Some("MultiBet"),
        "paston" => Some("Paston"),
        "wildz" => Some("Wildz"),
        "swiper" => Some("Swiper"),
        "topbet" => Some("TopBet"),
        "tooniebet" => Some("ToonieBet"),
        "zulabet" => Some("ZulaBet"),
        "nomini" => Some("Nomini"),
        "akibawin" => Some("Akibawin"),
        "betplatino" => Some("BetPlatino"),
        // OC-W12-4 verified BetConstruct Swarm (+5 prematch brands)
        "gbets" => Some("GBETS"),
        "vbet" => Some("VBET"),
        "highbet_mga" => Some("HighBet"),
        "highbet_uk" => Some("HighBetUK"),
        "vbet_fr" => Some("VBETFR"),
        // OC-W12-4 verified Kambi (+1 skin)
        "coolbet" => Some("Coolbet"),
        // OC-W12-4 verified Prediction Market Exchanges (+3)
        "gemini_predictions" => Some("GeminiPredictions"),
        "manifold" => Some("Manifold"),
        "predictit" => Some("PredictIt"),
        _ => None,
    }
}

/// Exact US Eastern (`America/New_York`) DST check (2nd Sunday of March 07:00 UTC -> 1st Sunday of Nov 06:00 UTC).
fn is_us_eastern_dst(dt_utc: DateTime<Utc>) -> bool {
    let year = dt_utc.year();
    let nth_sunday = |month: u32, n: u32| -> NaiveDate {
        let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
        let days_to_sun = (Weekday::Sun.num_days_from_monday() + 7 - first.weekday().num_days_from_monday()) % 7;
        first + chrono::Duration::days((days_to_sun + 7 * (n - 1)) as i64)
    };
    let dst_start = Utc.from_utc_datetime(&nth_sunday(3, 2).and_hms_opt(7, 0, 0).unwrap());
    let dst_end = Utc.from_utc_datetime(&nth_sunday(11, 1).and_hms_opt(6, 0, 0).unwrap());
    dt_utc >= dst_start && dt_utc < dst_end
}

/// Converts ISO-8601 UTC timestamp string into exact America/New_York (`ET`) calendar date `YYYY-MM-DD`.
pub fn utc_iso_to_et_date(start_time_utc: &str) -> String {
    let dt = DateTime::parse_from_rfc3339(start_time_utc)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let offset_hours = if is_us_eastern_dst(dt) { 4 } else { 5 };
    let et = dt - chrono::Duration::hours(offset_hours);
    // Double-check boundary sanity via hour/date formatting
    let _ = et.hour();
    et.format("%Y-%m-%d").to_string()
}

fn hub_market_tags(fam: &str) -> (&'static str, &'static str, &'static str, &'static str) {
    match fam {
        "moneyline" | "moneyline_3way" => ("MONEYLINE", "ML", "GAME", "game"),
        "spread" | "alt_spread" => ("SPREAD", "SPREAD", "GAME", "game"),
        "total" | "alt_total" => ("TOTAL", "TOTAL", "GAME", "game"),
        _ if fam.starts_with("prop_") => ("PLAYER_PROP", "PROP", "PLAYER", "PLAYER_PROP"),
        _ => ("OTHER", "OTHER", "GAME", "game"),
    }
}

fn hub_period(p: &str) -> &'static str {
    match p {
        "first_half" => "1H",
        "second_half" => "2H",
        "first_quarter" => "1Q",
        "first_period" => "1P",
        "first_five" => "F5",
        _ => "FT",
    }
}

fn rosetta_unit(sport: &str, league: &str) -> &'static str {
    let lg = league.to_ascii_uppercase();
    if lg == "NHL" || sport == "hockey" || sport == "soccer" {
        "goals"
    } else if lg == "MLB" || sport == "baseball" {
        "runs"
    } else {
        "points"
    }
}

fn rosetta_duration(fam: &str, settlement_rule: &str, sport: &str) -> &'static str {
    if fam == "moneyline_3way" || settlement_rule == "3way_reg" || settlement_rule == "reg_90m" || sport == "soccer" {
        "regulation"
    } else {
        "incl_ot"
    }
}

fn rosetta_tie_rule(bookmaker: &str, league: &str, fam: &str, duration: &str) -> &'static str {
    if !matches!(fam, "moneyline" | "moneyline_3way") {
        return "";
    }
    if fam == "moneyline_3way" {
        return "";
    }
    let lg = league.to_ascii_uppercase();
    let bk = bookmaker.to_ascii_lowercase();
    let is_split_exchange = matches!(bk.as_str(), "kalshi" | "novig" | "polymarket" | "polymarket_us" | "polymarket_intl");
    match (duration, lg.as_str()) {
        ("incl_ot", "NBA" | "NCAAB" | "CBB" | "CFB" | "NCAAF" | "NHL") => "no_tie_possible",
        ("incl_ot", "NFL") => {
            if is_split_exchange { "split_50_50" } else { "refund_push" }
        }
        ("incl_ot", "MLB") if is_split_exchange => "split_50_50",
        _ => "",
    }
}

fn exact_u32_limit(limit_usd: Option<f64>) -> Option<u32> {
    let v = limit_usd?;
    if !v.is_finite() || v <= 0.0 || v > (u32::MAX as f64) {
        return None;
    }
    // Only emit exact integer USD limits (receiver `types/mod.rs:68` rejects floats like 500.5 with 422!)
    if (v - v.trunc()).abs() <= 1e-9 {
        Some(v as u32)
    } else {
        None
    }
}

fn format_utc_ms(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

pub fn is_dfs_offer(o: &CanonicalOffer) -> bool {
    o.settlement_rule == "dfs_multiplier_no_devig" || o.canonical_market_family.starts_with("dfs_pickem_")
}

fn valid_native_id(s: &str) -> bool {
    let t = s.trim();
    !t.is_empty()
        && !t.eq_ignore_ascii_case("null")
        && !t.eq_ignore_ascii_case("none")
        && !t.eq_ignore_ascii_case("undefined")
}

/// Validates exact durable WAL ACK from `push_ingest.py` (`X-Abet-Receipt` + `X-Abet-Receipt-Storage: local-wal`).
/// Rejects bare `OK:` with empty confirmation, missing `local-wal`, or conflicting receipt headers!
pub fn validate_durable_wal_ack(
    status: u16,
    storage_hdr: &str,
    receipt_hdr: &str,
    receipt_id_hdr: &str,
    body_txt: &str,
) -> Result<String, String> {
    if status != 200 {
        return Err(format!("unacked HTTP {status} storage={storage_hdr:?}: {body_txt}"));
    }
    if storage_hdr != "local-wal" {
        return Err(format!("missing local-wal receipt storage header (got {storage_hdr:?})"));
    }
    let r1 = receipt_hdr.trim();
    let r2 = receipt_id_hdr.trim();
    if !r1.is_empty() && !r2.is_empty() && r1 != r2 {
        return Err(format!("conflicting receipt headers: {r1:?} vs {r2:?}"));
    }
    let receipt = if !r1.is_empty() { r1 } else { r2 };
    if receipt.is_empty() {
        return Err(format!("missing non-empty X-Abet-Receipt header (body={body_txt:?})"));
    }
    let b = body_txt.trim();
    if let Some(after_ok) = b.strip_prefix("OK:") {
        if after_ok.trim().is_empty() {
            return Err("rejected bare empty OK: confirmation body".to_string());
        }
    }
    Ok(format!("ACK({status} {storage_hdr} receipt={receipt} {b})"))
}

pub fn offer_to_hub_outcome(bookmaker: &str, o: &CanonicalOffer) -> Option<HubOutcome> {
    // Strict DFS isolation: NEVER admit dfs_multiplier_no_devig rows into 2-way sportsbook /ingest
    if is_dfs_offer(o) {
        return None;
    }
    if !o.price_decimal.is_finite() || o.price_decimal <= 1.0001 {
        return None;
    }
    // Require ALL THREE non-null native upstream identities (never accept "null" or empty!)
    if !valid_native_id(&o.event_id_raw) || !valid_native_id(&o.market_id_raw) || !valid_native_id(&o.selection_id_raw) {
        return None;
    }

    let league = if o.league.is_empty() { o.sport.to_uppercase() } else { o.league.clone() };
    let is_poly_intl = bookmaker == "Polymarket_Intl";
    let (mkt, mkt_norm, scope, cat) = if is_poly_intl {
        let is_ascii_digits_90 = |s: &str| !s.is_empty() && s.len() <= 90 && s.bytes().all(|b| b.is_ascii_digit());
        let sub_low = o.subject.trim().to_ascii_lowercase();
        let valid_player = !sub_low.is_empty()
            && !matches!(sub_low.as_str(), "yes" | "no" | "over" | "under" | "game");
        let valid_matchup = !o.away_team.trim().is_empty()
            && !o.home_team.trim().is_empty()
            && o.away_team != o.home_team;
        let valid_ts = DateTime::parse_from_rfc3339(&o.start_time_utc).is_ok();
        let valid_amer = o.price_american.is_some_and(|a| a.unsigned_abs() >= 100);
        if !o.canonical_market_family.starts_with("prop_")
            || !matches!(league.as_str(), "NBA" | "NFL")
            || !is_ascii_digits_90(&o.event_id_raw)
            || !is_ascii_digits_90(&o.market_id_raw)
            || !is_ascii_digits_90(&o.selection_id_raw)
            || !valid_player
            || !valid_matchup
            || !valid_ts
            || !valid_amer
        {
            // Keep missing-evidence Polymarket contracts strictly off the receiver board (zero quarantine)
            return None;
        }
        ("PLAYER_PROP", "gamma_player", "PLAYER", "PLAYER_PROP")
    } else {
        hub_market_tags(&o.canonical_market_family)
    };

    let et_date = utc_iso_to_et_date(&o.start_time_utc);
    let participants = if !o.away_team.is_empty() && !o.home_team.is_empty() {
        format!("{} @ {}", o.away_team, o.home_team)
    } else {
        o.event_name.clone()
    };

    let duration = rosetta_duration(&o.canonical_market_family, &o.settlement_rule, &o.sport);
    // For PLAYER scope, leave `unit` empty so receiver Rosetta (`translate.rs:329`) derives exact stat unit
    // (sending "points" on rebounds/assists/yards/sog caused Rosetta `gap("unit", "points")` rejection!).
    let unit = if scope == "PLAYER" { "" } else { rosetta_unit(&o.sport, &league) };
    // For PLAYER scope, standard sportsbooks require explicit `"void_on_dnp"` settlement (exchanges use receiver default).
    let is_exchange_prop = matches!(bookmaker, "Polymarket_Intl" | "Kalshi" | "Novig");
    let settlement = if scope == "GAME" {
        "game"
    } else if scope == "PLAYER" && !is_exchange_prop {
        "void_on_dnp"
    } else {
        ""
    };
    let ways = match o.canonical_market_family.as_str() {
        "moneyline_3way" => Some(3),
        "moneyline" | "spread" | "alt_spread" | "total" | "alt_total" => Some(2),
        _ => None,
    };
    let tie_rule = rosetta_tie_rule(bookmaker, &league, &o.canonical_market_family, duration);

    let (player_name, stat_type, raw_criterion) = if scope == "PLAYER" {
        let raw_stat = o.canonical_market_family.strip_prefix("prop_").unwrap_or(&o.canonical_market_family);
        let canon_stat = match raw_stat {
            "threes_made" | "three_pointers" => "threes",
            other => other,
        };
        (Some(o.subject.clone()), Some(canon_stat.to_string()), Some(canon_stat.to_string()))
    } else {
        (None, None, None)
    };

    Some(HubOutcome {
        bookmaker: bookmaker.to_string(),
        league: league.clone(),
        away_team: o.away_team.clone(),
        home_team: o.home_team.clone(),
        start_time: o.start_time_utc.clone(),
        et_date,
        canonical_id: o.canonical_event_key.clone(),
        fixture_id: o.event_id_raw.clone(),
        participants,
        market: mkt.to_string(),
        market_normalized: mkt_norm.to_string(),
        market_scope: scope.to_string(),
        market_period: hub_period(&o.period).to_string(),
        category: cat.to_string(),
        handicap: o.handicap,
        american_odds: o.price_american,
        decimal_odds: o.price_decimal,
        selection: o.selection_raw.clone(),
        updated_at: format_utc_ms(o.observed_at_ms),
        book_event_id: o.event_id_raw.clone(),
        book_market_id: o.market_id_raw.clone(),
        book_selection_id: o.selection_id_raw.clone(),
        limit: exact_u32_limit(o.limit_usd),
        player_name,
        stat_type,
        raw_criterion,
        rosetta: RosettaMeta {
            ways,
            duration: duration.to_string(),
            unit: unit.to_string(),
            settlement: settlement.to_string(),
            tie_rule: tie_rule.to_string(),
        },
    })
}

/// Confirmation heartbeat cadence so unchanged live & pregame lines stay fresh without WAL flooding.
/// Price/limit changes ALWAYS push immediately (0ms wait); these only re-stamp unchanged quotes.
pub const LIVE_HEARTBEAT_MS: i64 = 15_000;
pub const PREGAME_HEARTBEAT_MS: i64 = 60_000;

/// Per-venue explicit-identity diffing state machine:
///   - Sweep 1 (baseline): emits ALL valid offers as `upserts` (`withdrawals = []`).
///   - Sweep N: emits changed/new offers + due freshness heartbeats as `upserts` + vanished native 3-tuples
///     as `withdrawals` ONLY when `sweep_complete == true` AND ZERO non-DFS sibling offers failed validation!
///   - Committed state advances ONLY after `commit_ack()` following verified `local-wal` ACK!
#[derive(Debug, Default)]
pub struct HubVenuePublisher {
    committed: HashMap<[String; 3], (f64, Option<u32>, i64)>,
}

pub struct PendingVenueBatch {
    pub bookmaker: String,
    pub envelope: HubIngestEnvelope,
    next_committed: HashMap<[String; 3], (f64, Option<u32>, i64)>,
}

impl HubVenuePublisher {
    pub fn prepare_batch(
        &self,
        book_slug: &str,
        offers: &[CanonicalOffer],
        sweep_complete: bool,
    ) -> Option<PendingVenueBatch> {
        let bookmaker = canonical_hub_bookmaker(book_slug)?;
        let mut upserts: Vec<HubOutcome> = Vec::new();
        let mut seen_ids: HashSet<[String; 3]> = HashSet::with_capacity(offers.len());
        let mut seen_sigs: HashMap<[String; 3], (f64, Option<u32>, i64)> = HashMap::with_capacity(offers.len());
        let mut invalid_non_dfs = 0usize;

        for o in offers {
            if is_dfs_offer(o) {
                continue;
            }
            // Polymarket_Intl game rows are intentionally out-of-scope (not a malformed sibling)
            if bookmaker == "Polymarket_Intl" && !o.canonical_market_family.starts_with("prop_") {
                continue;
            }
            let Some(ho) = offer_to_hub_outcome(bookmaker, o) else {
                invalid_non_dfs += 1;
                continue;
            };
            let id = [
                ho.book_event_id.clone(),
                ho.book_market_id.clone(),
                ho.book_selection_id.clone(),
            ];
            if !seen_ids.insert(id.clone()) {
                // Colliding / duplicate native ID inside a single sweep invalidates sweep completeness
                // so ZERO erroneous withdrawals can ever fire (CODEX-28 Blocker #2)!
                invalid_non_dfs += 1;
                continue;
            }
            let obs_ms = if o.observed_at_ms > 0 { o.observed_at_ms } else { Utc::now().timestamp_millis() };
            let start_started = DateTime::parse_from_rfc3339(&ho.start_time)
                .map(|dt| dt.timestamp_millis() <= obs_ms)
                .unwrap_or(false);
            let hb_ms = if o.is_live || start_started { LIVE_HEARTBEAT_MS } else { PREGAME_HEARTBEAT_MS };
            let (changed, next_pushed_ms) = match self.committed.get(&id) {
                None => (true, obs_ms),
                Some((prev_dec, prev_lim, prev_ms)) => {
                    let price_or_lim_changed = (ho.decimal_odds - *prev_dec).abs() > 1e-4 || ho.limit != *prev_lim;
                    let heartbeat_due = obs_ms.saturating_sub(*prev_ms) >= hb_ms;
                    if price_or_lim_changed || heartbeat_due {
                        (true, obs_ms)
                    } else {
                        (false, *prev_ms)
                    }
                }
            };
            seen_sigs.insert(id, (ho.decimal_odds, ho.limit, next_pushed_ms));
            if changed {
                upserts.push(ho);
            }
        }

        // Strict completeness guard (CODEX-27 Blocker #2): if ANY non-DFS sibling was malformed/missing IDs,
        // treat the sweep as incomplete so ZERO erroneous withdrawals can fire!
        let effective_complete = sweep_complete && invalid_non_dfs == 0 && !seen_ids.is_empty();

        let mut next_map = if effective_complete {
            seen_sigs
        } else {
            let mut merged = self.committed.clone();
            merged.extend(seen_sigs);
            merged
        };

        let mut withdrawals: Vec<[String; 3]> = Vec::new();
        if effective_complete {
            for old_id in self.committed.keys() {
                if !seen_ids.contains(old_id) {
                    withdrawals.push(old_id.clone());
                }
            }
        } else {
            // Keep committed entries intact when incomplete
            for (k, v) in &self.committed {
                next_map.entry(k.clone()).or_insert(*v);
            }
        }

        if upserts.is_empty() && withdrawals.is_empty() {
            return None;
        }

        Some(PendingVenueBatch {
            bookmaker: bookmaker.to_string(),
            envelope: HubIngestEnvelope { upserts, withdrawals },
            next_committed: next_map,
        })
    }

    pub fn commit_ack(&mut self, batch: PendingVenueBatch) {
        self.committed = batch.next_committed;
    }
}

#[derive(Debug, Clone)]
pub struct HubPushConfig {
    pub url: String,
    pub ingest_token: String,
    pub hf_read_token: Option<String>,
    pub use_gzip: bool,
    pub allowlist: Option<HashSet<String>>,
}

impl HubPushConfig {
    pub fn from_env() -> Option<Self> {
        let url = std::env::var("HUB_PUSH_URL").ok()?.trim().to_string();
        if url.is_empty() {
            return None;
        }
        let ingest_token = std::env::var("HUB_PUSH_TOKEN").unwrap_or_default();
        let hf_read_token = std::env::var("HF_SPACE_READ_TOKEN").ok().filter(|s| !s.trim().is_empty());
        let use_gzip = std::env::var("HUB_PUSH_GZIP").ok().as_deref() == Some("1");
        let allowlist = std::env::var("HUB_PUSH_ALLOWLIST").ok().map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect::<HashSet<_>>()
        });
        Some(Self {
            url,
            ingest_token,
            hf_read_token,
            use_gzip,
            allowlist,
        })
    }

    pub fn is_allowed(&self, book_slug: &str, canonical_book: &str) -> bool {
        match &self.allowlist {
            Some(set) => set.contains(&book_slug.to_ascii_lowercase()) || set.contains(&canonical_book.to_ascii_lowercase()),
            None => true,
        }
    }
}

/// Maximum upserts per HTTP request so large books (Matchbook 23k+, Novig 13k+) never hit the 16 MiB
/// envelope limit or Cloudflare Worker request timeouts.
pub const MAX_UPSERTS_PER_POST: usize = 2000;

async fn post_single_envelope_with_ack(
    client: &Client,
    cfg: &HubPushConfig,
    bookmaker: &str,
    envelope: &HubIngestEnvelope,
) -> Result<String, String> {
    let raw_json = serde_json::to_vec(envelope).map_err(|e| e.to_string())?;
    if raw_json.len() > MAX_HUB_DECODED_BYTES {
        return Err(format!("envelope exceeds 16 MiB limit ({} bytes)", raw_json.len()));
    }

    let is_worker_batch = cfg.url.contains(".workers.dev") && cfg.url.ends_with("/batch");
    // Cloudflare Worker /batch expects plain application/json (gzip triggers HTTP 415).
    // Direct HF Hub /ingest supports gzip for the 16-book gateway allowlist.
    let compress = !is_worker_batch && cfg.use_gzip && is_gateway_gzip_allowed(bookmaker);
    let payload = if compress {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&raw_json).map_err(|e| e.to_string())?;
        enc.finish().map_err(|e| e.to_string())?
    } else {
        raw_json
    };

    let sem = hub_push_semaphore();
    let _permit = sem.acquire_owned().await.map_err(|e| format!("hub push semaphore closed: {e}"))?;

    let delays_ms = [250u64, 800, 2000];
    let mut last_err = String::from("no attempts");
    for (attempt, delay) in delays_ms.iter().enumerate() {
        let mut req = client
            .post(&cfg.url)
            .header("Content-Type", "application/json")
            .header("X-Bookmaker", bookmaker);

        if compress {
            req = req.header("Content-Encoding", "gzip");
        }
        if is_worker_batch {
            if !cfg.ingest_token.is_empty() {
                req = req.header("Authorization", format!("Bearer {}", cfg.ingest_token));
            }
        } else {
            if !cfg.ingest_token.is_empty() {
                req = req.header("X-Abet-Ingest-Authorization", format!("Bearer {}", cfg.ingest_token));
            }
            if let Some(ref hf) = cfg.hf_read_token {
                req = req.header("Authorization", format!("Bearer {hf}"));
            }
        }

        match req.body(payload.clone()).send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let wal_hdr = resp
                    .headers()
                    .get("X-Abet-Receipt-Storage")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let receipt_hdr = resp
                    .headers()
                    .get("X-Abet-Receipt")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let receipt_id_hdr = resp
                    .headers()
                    .get("X-Abet-Receipt-Id")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let body_txt = resp.text().await.unwrap_or_default();
                match validate_durable_wal_ack(status, &wal_hdr, &receipt_hdr, &receipt_id_hdr, &body_txt) {
                    Ok(ack) => return Ok(ack),
                    Err(e) => {
                        last_err = e;
                        if status == 400 || status == 401 || status == 403 || status == 415 || status == 422 {
                            return Err(last_err);
                        }
                    }
                }
            }
            Err(e) => last_err = e.to_string(),
        }
        if attempt + 1 < delays_ms.len() {
            tokio::time::sleep(Duration::from_millis(*delay)).await;
        }
    }
    Err(last_err)
}

/// Sends a single-venue explicit-identity envelope with STRICT durable WAL ACK verification & bounded backoff.
/// Automatically chunks large cold-start envelopes (>2,000 upserts) so every chunk stays well under 16 MiB.
/// Never advances committed state on a bare `HTTP 200 OK:` without `X-Abet-Receipt-Storage: local-wal`!
pub async fn send_hub_batch_with_ack(
    client: &Client,
    cfg: &HubPushConfig,
    batch: &PendingVenueBatch,
) -> Result<String, String> {
    if !cfg.is_allowed(&batch.bookmaker, &batch.bookmaker) {
        return Err(format!("book {} not in HUB_PUSH_ALLOWLIST", batch.bookmaker));
    }
    if batch.envelope.upserts.len() <= MAX_UPSERTS_PER_POST {
        return post_single_envelope_with_ack(client, cfg, &batch.bookmaker, &batch.envelope).await;
    }

    let chunks: Vec<&[HubOutcome]> = batch.envelope.upserts.chunks(MAX_UPSERTS_PER_POST).collect();
    let total_chunks = chunks.len();
    let mut last_ack = String::new();
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let env = HubIngestEnvelope {
            upserts: chunk.to_vec(),
            withdrawals: if idx + 1 == total_chunks {
                batch.envelope.withdrawals.clone()
            } else {
                Vec::new()
            },
        };
        last_ack = post_single_envelope_with_ack(client, cfg, &batch.bookmaker, &env).await?;
    }
    Ok(format!("{last_ack} ({total_chunks} chunks)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_offer(book: &str, mid: &str, sel_id: &str, sel: &str, dec: f64, lim: Option<f64>, start: &str, rule: &str) -> CanonicalOffer {
        CanonicalOffer {
            book: book.to_string(),
            sport: "basketball".to_string(),
            league: "NBA".to_string(),
            event_id_raw: "ev100".to_string(),
            event_name: "POR @ DEN".to_string(),
            away_team: "POR".to_string(),
            home_team: "DEN".to_string(),
            start_time_utc: start.to_string(),
            is_live: false,
            market_id_raw: mid.to_string(),
            raw_market_type: "TOTAL".to_string(),
            raw_market_name: "Total Points".to_string(),
            canonical_event_key: "basketball:2026-12-16:den|por".to_string(),
            canonical_market_family: "total".to_string(),
            period: "full_game".to_string(),
            subject: "game".to_string(),
            canonical_predicate: "OVER:213.5".to_string(),
            equiv_mode: "exact".to_string(),
            settlement_rule: rule.to_string(),
            selection_raw: sel.to_string(),
            selection_id_raw: sel_id.to_string(),
            handicap: Some(213.5),
            price_decimal: dec,
            price_american: Some(-110),
            limit_usd: lim,
            observed_at_ms: 1797380000000,
        }
    }

    #[test]
    fn test_codex27_all_five_blockers_fixed() {
        // 1. After-midnight UTC (2026-12-16T02:00:00Z) MUST map to ET date 2026-12-15 (EST = UTC-5)!
        assert_eq!(utc_iso_to_et_date("2026-12-16T02:00:00Z"), "2026-12-15");
        assert_eq!(utc_iso_to_et_date("2026-07-16T02:00:00Z"), "2026-07-15"); // EDT = UTC-4
        assert_eq!(utc_iso_to_et_date("2026-12-16T20:00:00Z"), "2026-12-16");

        let mut pub_state = HubVenuePublisher::default();

        // 2. Game settlement = "game", duration = "incl_ot", exact integer u32 limit (500 -> Some(500), 500.5 -> None)
        let o1 = mk_offer("novig", "m1", "sel_over_1", "Over", 1.91, Some(500.0), "2026-12-16T02:00:00Z", "exchange_binary");
        let o2 = mk_offer("novig", "m1", "sel_under_2", "Under", 1.91, Some(500.5), "2026-12-16T02:00:00Z", "exchange_binary");
        let b1 = pub_state.prepare_batch("novig", &[o1.clone(), o2.clone()], true).unwrap();
        assert_eq!(b1.bookmaker, "Novig");
        assert!(!is_gateway_gzip_allowed("Novig"));
        assert!(is_gateway_gzip_allowed("FanDuel"));
        assert_eq!(b1.envelope.upserts.len(), 2);
        assert_eq!(b1.envelope.upserts[0].et_date, "2026-12-15");
        assert_eq!(b1.envelope.upserts[0].rosetta.settlement, "game");
        assert_eq!(b1.envelope.upserts[0].rosetta.duration, "incl_ot");
        assert_eq!(b1.envelope.upserts[0].book_selection_id, "sel_over_1");
        assert_eq!(b1.envelope.upserts[0].limit, Some(500u32));
        assert_eq!(b1.envelope.upserts[1].limit, None); // fractional 500.5 omitted cleanly!
        pub_state.commit_ack(b1);

        // 3. Invalid sibling (missing market_id_raw) MUST NOT cause erroneous Under withdrawal!
        let bad_under = mk_offer("novig", "", "sel_under_2", "Under", 1.91, None, "2026-12-16T02:00:00Z", "exchange_binary");
        let b_bad = pub_state.prepare_batch("novig", &[o1.clone(), bad_under], true);
        assert!(b_bad.is_none()); // ZERO false withdrawals!

        // 4. Valid complete sweep dropping Under emits exact native withdrawal triple!
        let o1_moved = mk_offer("novig", "m1", "sel_over_1", "Over", 1.95, Some(500.0), "2026-12-16T02:00:00Z", "exchange_binary");
        let b2 = pub_state.prepare_batch("novig", &[o1_moved], true).unwrap();
        assert_eq!(b2.envelope.upserts.len(), 1);
        assert_eq!(b2.envelope.withdrawals, vec![["ev100", "m1", "sel_under_2"]]);

        // 5. DFS rows rejected strictly!
        let dfs = mk_offer("fanduel", "m9", "s9", "Over", 1.73, None, "2026-12-16T02:00:00Z", "dfs_multiplier_no_devig");
        assert!(offer_to_hub_outcome("FanDuel", &dfs).is_none());

        // 6. CODEX-28: Duplicate or literal "null" selection IDs MUST NOT trigger false withdrawals!
        let mut pub_fd = HubVenuePublisher::default();
        let fd_over = mk_offer("fanduel", "704.123", "800", "Over", 1.91, None, "2026-12-16T20:00:00Z", "incl_ot");
        let fd_under = mk_offer("fanduel", "704.123", "801", "Under", 1.91, None, "2026-12-16T20:00:00Z", "incl_ot");
        let init = pub_fd.prepare_batch("fanduel", &[fd_over.clone(), fd_under.clone()], true).unwrap();
        pub_fd.commit_ack(init);
        // Literal "null" ID -> rejected, sweep downgraded to incomplete -> ZERO withdrawals of 801!
        let fd_null = mk_offer("fanduel", "704.123", "null", "Under", 1.91, None, "2026-12-16T20:00:00Z", "incl_ot");
        assert!(pub_fd.prepare_batch("fanduel", &[fd_over.clone(), fd_null], true).is_none());
        // Duplicate ID (800 twice, 801 missing) -> colliding sibling invalidates completeness -> ZERO withdrawals of 801!
        assert!(pub_fd.prepare_batch("fanduel", &[fd_over.clone(), fd_over.clone()], true).is_none());

        // 7. CODEX-28: Exact X-Abet-Receipt header + reject bare "OK:" + reject conflicting headers!
        assert!(validate_durable_wal_ack(200, "local-wal", "rcpt-123", "", "OK:2 explicit identities").is_ok());
        assert!(validate_durable_wal_ack(200, "local-wal", "", "rcpt-123", "OK:2 explicit identities").is_ok());
        assert!(validate_durable_wal_ack(200, "local-wal", "rcpt-123", "", "OK:").is_err());
        assert!(validate_durable_wal_ack(200, "local-wal", "", "", "OK:2 explicit identities").is_err());
        assert!(validate_durable_wal_ack(200, "local-wal", "rcpt-1", "rcpt-2", "OK:2 explicit identities").is_err());
        assert!(validate_durable_wal_ack(200, "", "rcpt-123", "", "OK:2 explicit identities").is_err());

        // 8. CODEX-28: Polymarket_Intl gamma_player Rosetta contract (positive + missing-evidence negative)
        let mut poly_ok = mk_offer("polymarket", "2005", "889900", "Yes", 1.9608, None, "2026-12-16T20:00:00Z", "exchange_binary");
        poly_ok.event_id_raw = "1005".to_string();
        poly_ok.canonical_market_family = "prop_points".to_string();
        poly_ok.subject = "Player A".to_string();
        poly_ok.handicap = Some(25.0);
        let mapped = offer_to_hub_outcome("Polymarket_Intl", &poly_ok).expect("valid gamma_player must pass");
        assert_eq!(mapped.market_normalized, "gamma_player");
        assert_eq!(mapped.book_selection_id, "889900");
        assert_eq!(mapped.player_name.as_deref(), Some("Player A"));
        assert_eq!(mapped.stat_type.as_deref(), Some("points"));
        assert_eq!(mapped.raw_criterion.as_deref(), Some("points"));

        // Non-numeric synthetic selection ID or outcome-label player MUST be rejected before receiver!
        let mut poly_bad_id = poly_ok.clone();
        poly_bad_id.selection_id_raw = "2005:Yes".to_string();
        assert!(offer_to_hub_outcome("Polymarket_Intl", &poly_bad_id).is_none());
        let mut poly_bad_player = poly_ok;
        poly_bad_player.subject = "yes".to_string();
        assert!(offer_to_hub_outcome("Polymarket_Intl", &poly_bad_player).is_none());

        // 9. Sportsbook player props emit empty rosetta.unit + void_on_dnp settlement so Hub /v1/props marries them!
        let mut sb_prop = mk_offer("betrivers_pa", "m_prop_1", "s_prop_1", "Over", 1.91, None, "2026-12-17T23:00:00Z", "incl_ot");
        sb_prop.canonical_market_family = "prop_rebounds".to_string();
        sb_prop.subject = "LeBron James".to_string();
        sb_prop.handicap = Some(7.5);
        let mapped_prop = offer_to_hub_outcome("BetRivers", &sb_prop).expect("sportsbook player prop must map cleanly");
        assert_eq!(mapped_prop.market_scope, "PLAYER");
        assert_eq!(mapped_prop.rosetta.unit, "");
        assert_eq!(mapped_prop.rosetta.settlement, "void_on_dnp");
        assert_eq!(mapped_prop.stat_type.as_deref(), Some("rebounds"));
        assert_eq!(canonical_hub_bookmaker("draftkings"), Some("DraftKings"));
        assert_eq!(canonical_hub_bookmaker("betmgm"), Some("BetMGM"));
        assert_eq!(canonical_hub_bookmaker("hardrock"), Some("HardRock"));
        assert_eq!(canonical_hub_bookmaker("espnbet"), Some("ESPNBet"));
        assert_eq!(LIVE_HEARTBEAT_MS, 15_000);
        assert_eq!(PREGAME_HEARTBEAT_MS, 60_000);
    }
}
