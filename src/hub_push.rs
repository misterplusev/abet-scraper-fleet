//! Explicit-Identity Hub Ingest Publisher (`CODEX-26` Verified Zero-Quarantine Contract).
//!
//! Matches `live-board-receiver/src/ingest.rs` + `deploy/hf_docker_hub/push_ingest.py`:
//!   - Single venue per POST (`X-Bookmaker: <CanonicalHubBook>`), NEVER mixed books.
//!   - Explicit native IDs on every `HubOutcome` (`book_event_id`, `book_market_id`, `book_selection_id`)
//!     and explicit 3-part withdrawals `[[book_event_id, book_market_id, book_selection_id]]`.
//!   - Full baseline emitted on first sweep; subsequent sweeps emit changed upserts + vanished
//!     withdrawals ONLY after a complete valid sweep (`errors_count == 0 && !offers.is_empty()`).
//!   - Durable WAL ACK verification (`HTTP 200` + `X-Abet-Receipt-Storage: local-wal` or `OK:` body)
//!     before advancing committed state; bounded exponential retries on transient errors/429/5xx.
//!   - Strict DFS isolation: skips `dfs_multiplier_no_devig` offers from 2-way sportsbook `/ingest`.
//!   - Optional gzip (`Content-Encoding: gzip`) ONLY when `HUB_PUSH_GZIP=1` (matches `ABET_FLEET_GZIP=1`).
//!   - Private Space auth split: `X-Abet-Ingest-Authorization: Bearer <HUB_PUSH_TOKEN>` + optional
//!     `Authorization: Bearer <HF_SPACE_READ_TOKEN>` for private HuggingFace Space front door.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use flate2::{write::GzEncoder, Compression};
use reqwest::Client;
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

pub const MAX_HUB_DECODED_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct RosettaMeta {
    pub duration: String,
    pub unit: String,
    pub settlement: String,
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
    pub limit: Option<f64>,
    pub rosetta: RosettaMeta,
}

#[derive(Debug, Clone, Serialize)]
pub struct HubIngestEnvelope {
    pub upserts: Vec<HubOutcome>,
    pub withdrawals: Vec<[String; 3]>,
}

/// Maps internal Rust fleet book slugs to exact canonical Hub `X-Bookmaker` names (`FLEET_BOOKS`).
pub fn canonical_hub_bookmaker(book: &str) -> Option<&'static str> {
    match book {
        "fanduel" => Some("FanDuel"),
        "matchbook" => Some("Matchbook"),
        "prophetx" => Some("ProphetX"),
        "betopenly" => Some("BetOpenly"),
        "kalshi" => Some("Kalshi"),
        "polymarket" => Some("Polymarket_Intl"),
        "betonline" => Some("BetOnline"),
        "betrivers_pa" | "betrivers_nj" | "betrivers_ny" | "betrivers_il" | "betrivers_mi" | "betrivers_on" => Some("BetRivers"),
        "betparx_pa" | "betparx_md" => Some("BetParx"),
        "ballybet" => Some("BallyBet"),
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
        _ => None,
    }
}

fn hub_market_tags(fam: &str) -> (&'static str, &'static str, &'static str, &'static str) {
    // Returns (market, market_normalized, market_scope, category)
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

fn format_utc_ms(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

pub fn offer_to_hub_outcome(bookmaker: &str, o: &CanonicalOffer) -> Option<HubOutcome> {
    // Strict DFS isolation: NEVER admit dfs_multiplier_no_devig rows into 2-way sportsbook /ingest
    if o.settlement_rule == "dfs_multiplier_no_devig" || o.canonical_market_family.starts_with("dfs_pickem_") {
        return None;
    }
    if !o.price_decimal.is_finite() || o.price_decimal <= 1.0001 {
        return None;
    }
    if o.event_id_raw.is_empty() || o.market_id_raw.is_empty() || o.selection_raw.is_empty() {
        return None;
    }

    let (mkt, mkt_norm, scope, cat) = hub_market_tags(&o.canonical_market_family);
    let et_date = if o.start_time_utc.len() >= 10 {
        o.start_time_utc[..10].to_string()
    } else {
        Utc::now().format("%Y-%m-%d").to_string()
    };
    let participants = if !o.away_team.is_empty() && !o.home_team.is_empty() {
        format!("{} @ {}", o.away_team, o.home_team)
    } else {
        o.event_name.clone()
    };
    let sel_id = match o.handicap {
        Some(h) => format!("{}|{:.3}", o.selection_raw, h),
        None => o.selection_raw.clone(),
    };
    let duration = match o.settlement_rule.as_str() {
        "reg_90m" | "3way_reg" => "reg_90m",
        "exchange_binary" => "exchange_binary",
        _ => "incl_ot",
    };

    Some(HubOutcome {
        bookmaker: bookmaker.to_string(),
        league: if o.league.is_empty() { o.sport.to_uppercase() } else { o.league.clone() },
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
        book_selection_id: sel_id,
        limit: o.limit_usd,
        rosetta: RosettaMeta {
            duration: duration.to_string(),
            unit: "points".to_string(),
            settlement: o.settlement_rule.clone(),
        },
    })
}

/// Per-venue explicit-identity diffing state machine:
///   - Sweep 1 (baseline): emits ALL valid offers as `upserts` (`withdrawals = []`).
///   - Sweep N: emits changed/new offers as `upserts` + vanished native 3-tuples as `withdrawals`
///     ONLY when `sweep_complete == true` (zero errors & non-empty sweep!).
///   - Committed state advances ONLY after `commit_ack()` is called following a verified Hub WAL ACK!
#[derive(Debug, Default)]
pub struct HubVenuePublisher {
    committed: HashMap<[String; 3], (f64, Option<f64>)>,
}

pub struct PendingVenueBatch {
    pub bookmaker: String,
    pub envelope: HubIngestEnvelope,
    next_committed: HashMap<[String; 3], (f64, Option<f64>)>,
}

impl HubVenuePublisher {
    pub fn prepare_batch(
        &self,
        book_slug: &str,
        offers: &[CanonicalOffer],
        sweep_complete: bool,
    ) -> Option<PendingVenueBatch> {
        let bookmaker = canonical_hub_bookmaker(book_slug)?;
        let mut next_map: HashMap<[String; 3], (f64, Option<f64>)> = if sweep_complete {
            HashMap::with_capacity(offers.len())
        } else {
            self.committed.clone()
        };

        let mut upserts: Vec<HubOutcome> = Vec::new();
        let mut seen_ids: HashSet<[String; 3]> = HashSet::with_capacity(offers.len());

        for o in offers {
            let Some(ho) = offer_to_hub_outcome(bookmaker, o) else {
                continue;
            };
            let id = [
                ho.book_event_id.clone(),
                ho.book_market_id.clone(),
                ho.book_selection_id.clone(),
            ];
            if !seen_ids.insert(id.clone()) {
                continue;
            }
            let sig = (ho.decimal_odds, ho.limit);
            let changed = match self.committed.get(&id) {
                None => true,
                Some((prev_dec, prev_lim)) => (sig.0 - *prev_dec).abs() > 1e-4 || sig.1 != *prev_lim,
            };
            next_map.insert(id, sig);
            if changed {
                upserts.push(ho);
            }
        }

        // Emit explicit 3-part withdrawals ONLY after a complete valid sweep with non-empty offers
        let mut withdrawals: Vec<[String; 3]> = Vec::new();
        if sweep_complete && !seen_ids.is_empty() {
            for old_id in self.committed.keys() {
                if !seen_ids.contains(old_id) {
                    withdrawals.push(old_id.clone());
                }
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

/// Sends a single-venue explicit-identity envelope with durable WAL ACK check & bounded backoff.
pub async fn send_hub_batch_with_ack(
    client: &Client,
    cfg: &HubPushConfig,
    batch: &PendingVenueBatch,
) -> Result<String, String> {
    if !cfg.is_allowed(&batch.bookmaker, &batch.bookmaker) {
        return Err(format!("book {} not in HUB_PUSH_ALLOWLIST", batch.bookmaker));
    }
    let raw_json = serde_json::to_vec(&batch.envelope).map_err(|e| e.to_string())?;
    if raw_json.len() > MAX_HUB_DECODED_BYTES {
        return Err(format!("envelope exceeds 16 MiB limit ({} bytes)", raw_json.len()));
    }

    let payload = if cfg.use_gzip {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&raw_json).map_err(|e| e.to_string())?;
        enc.finish().map_err(|e| e.to_string())?
    } else {
        raw_json
    };

    let delays_ms = [200u64, 600, 1500];
    let mut last_err = String::from("no attempts");
    for (attempt, delay) in delays_ms.iter().enumerate() {
        let mut req = client
            .post(&cfg.url)
            .header("Content-Type", "application/json")
            .header("X-Bookmaker", &batch.bookmaker);

        if cfg.use_gzip {
            req = req.header("Content-Encoding", "gzip");
        }
        if !cfg.ingest_token.is_empty() {
            req = req.header("X-Abet-Ingest-Authorization", format!("Bearer {}", cfg.ingest_token));
        }
        if let Some(ref hf) = cfg.hf_read_token {
            req = req.header("Authorization", format!("Bearer {hf}"));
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
                let body_txt = resp.text().await.unwrap_or_default();
                if status == 200 && (wal_hdr == "local-wal" || body_txt.starts_with("OK:")) {
                    return Ok(format!("ACK({status} {wal_hdr} {body_txt})"));
                }
                last_err = format!("unacked HTTP {status}: {body_txt}");
                if status == 400 || status == 401 || status == 403 || status == 422 {
                    return Err(last_err); // Do not retry permanent contract/auth rejections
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

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_offer(book: &str, mid: &str, sel: &str, dec: f64, rule: &str) -> CanonicalOffer {
        CanonicalOffer {
            book: book.to_string(),
            sport: "basketball".to_string(),
            league: "NBA".to_string(),
            event_id_raw: "ev100".to_string(),
            event_name: "POR @ DEN".to_string(),
            away_team: "POR".to_string(),
            home_team: "DEN".to_string(),
            start_time_utc: "2026-12-16T02:00:00Z".to_string(),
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
            handicap: Some(213.5),
            price_decimal: dec,
            price_american: Some(-110),
            limit_usd: Some(500.0),
            observed_at_ms: 1797380000000,
        }
    }

    #[test]
    fn test_baseline_delta_tombstone_and_dfs_rejection() {
        let mut pub_state = HubVenuePublisher::default();

        // 1. Baseline sweep emits initial offer
        let o1 = mk_offer("fanduel", "m1", "Over", 1.91, "incl_ot");
        let o2 = mk_offer("fanduel", "m1", "Under", 1.91, "incl_ot");
        let b1 = pub_state.prepare_batch("fanduel", &[o1.clone(), o2.clone()], true).unwrap();
        assert_eq!(b1.bookmaker, "FanDuel");
        assert_eq!(b1.envelope.upserts.len(), 2);
        assert!(b1.envelope.withdrawals.is_empty());
        assert_eq!(b1.envelope.upserts[0].book_event_id, "ev100");
        pub_state.commit_ack(b1);

        // 2. Identical repeat emits NOTHING (no empty envelopes!)
        assert!(pub_state.prepare_batch("fanduel", &[o1.clone(), o2.clone()], true).is_none());

        // 3. Partial/failed sweep preserves last-good state (ZERO false withdrawals!)
        let b_partial = pub_state.prepare_batch("fanduel", &[o1.clone()], false);
        assert!(b_partial.is_none());

        // 4. Complete sweep with 1 price change + 1 vanished offer emits 1 upsert + 1 withdrawal!
        let o1_moved = mk_offer("fanduel", "m1", "Over", 1.95, "incl_ot");
        let b2 = pub_state.prepare_batch("fanduel", &[o1_moved], true).unwrap();
        assert_eq!(b2.envelope.upserts.len(), 1);
        assert_eq!(b2.envelope.withdrawals.len(), 1);
        assert_eq!(b2.envelope.withdrawals[0], ["ev100", "m1", "Under|213.500"]);

        // 5. DFS multiplier rows are strictly rejected from 2-way sportsbook /ingest!
        let dfs_o = mk_offer("fanduel", "m9", "Over", 1.73, "dfs_multiplier_no_devig");
        assert!(offer_to_hub_outcome("FanDuel", &dfs_o).is_none());
    }
}
