//! Compact In-Memory Delta-Only Emitter + Unlimited Server-Side Contract Tick Ledger (Rust).
//!
//! Two distinct layers (TradingView model on 16 GB Space #3 RAM):
//!   1. **Normalized Delta Storage Ledger (`series_by_key` + `events_by_id`)**:
//!      - Event metadata (`book`, `sport`, `league`, `event_id`, `event_name`, `away_team`,
//!        `home_team`, `canonical_event_key`) is stored ONCE per unique `(book, event_id)`
//!        (~2,000 entries = <1 MB total) instead of duplicated across 1.5M+ contracts!
//!      - Records the first-seen tick AND every subsequent price, line, or major limit delta
//!        for EVERY contract with ZERO artificial 80-tick cap (`~32 bytes/tick`).
//!      - Evicts expired contracts unseen for >6 hours (already archived permanently via Hub
//!        hourly Parquet) so 24/7 cloud RAM stays rock-steady with >12 GB headroom.
//!   2. **Live Telemetry Broadcast (`PriceDelta` + `BookHeartbeat`)**:
//!      - Always emits real price changes (`|Δdecimal| > 0.0001`), line moves, or major limit jumps
//!        (`|Δlimit| >= $250` AND ratio `>= 1.5x` or `<= 0.67x`) onto the real-time broadcast bus.
//!      - Emits compact per-book `BookHeartbeat` frames on every completed scrape cycle so
//!        WebSocket-connected charts advance their live ray smoothly with zero browser polling.

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::sync::Arc;

use flate2::{write::GzEncoder, Compression};
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

/// Packed 32-byte server-side tick (1,000,000 ticks ~ 32 MB RAM).
#[derive(Debug, Clone, Copy, Serialize)]
pub struct StoredTick {
    pub t: i64,
    pub a: Option<i32>,
    pub d: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub l: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lim: Option<f32>,
    pub s: char,
}

#[derive(Debug, Clone)]
pub struct EventMeta {
    pub book: Arc<str>,
    pub sport: Arc<str>,
    pub league: Arc<str>,
    pub event_id: Arc<str>,
    pub event_name: Arc<str>,
    pub away_team: Arc<str>,
    pub home_team: Arc<str>,
    pub canonical_event_key: Arc<str>,
}

/// Compact internal per-contract series (~120 bytes overhead instead of ~3 KB!).
#[derive(Debug, Clone)]
pub struct CompactContractSeries {
    pub event_idx: u32,
    pub market_id: Box<str>,
    pub market_family: Arc<str>,
    pub period: Arc<str>,
    pub selection_id: Box<str>,
    pub selection_raw: Box<str>,
    pub subject: Box<str>,
    pub handicap: Option<f32>,
    pub last_seen_ms: i64,
    pub ticks: Vec<StoredTick>,
}

/// Wire JSON representation returned by `/api/series` and `/ws/telemetry` snapshots.
#[derive(Debug, Clone, Serialize)]
pub struct ContractSeriesView {
    pub book: String,
    pub sport: String,
    pub league: String,
    pub event_id: String,
    pub event_name: String,
    pub away_team: String,
    pub home_team: String,
    pub market_id: String,
    pub market_family: String,
    pub period: String,
    pub selection_id: String,
    pub selection_raw: String,
    pub subject: String,
    pub handicap: Option<f64>,
    pub canonical_event_key: String,
    pub last_seen_ms: i64,
    pub ticks: Vec<StoredTick>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PriceDelta {
    /// Global monotonic delta sequence (1, 2, 3, ...): `seq == total_deltas_emitted` for the last delta,
    /// so a persisted archive can prove zero gaps by checking the seq range is contiguous.
    pub seq: u64,
    pub book: String,
    pub sport: String,
    pub league: String,
    pub event_id: String,
    pub event_name: String,
    pub market_id: String,
    pub market_family: String,
    pub period: String,
    pub selection_id: String,
    pub selection_raw: String,
    pub subject: String,
    pub predicate: String,
    pub handicap: Option<f64>,
    pub canonical_offer_key: String,
    pub prev_decimal: Option<f64>,
    pub new_decimal: f64,
    pub new_american: Option<i32>,
    pub prev_limit_usd: Option<f64>,
    pub new_limit_usd: Option<f64>,
    pub limit_raised_odds_shortened: bool,
    pub observed_at_ms: i64,
    /// Stable contract key (the ledger's 64-bit hash as i64), the same across restarts.
    pub k: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct BookHeartbeat {
    pub kind: &'static str,
    pub book: String,
    pub ts_ms: i64,
    pub cycles: u64,
    pub offers: usize,
    pub cycle_ms: f64,
    pub errors: usize,
    /// Cumulative deltas emitted by this book since process start.
    pub deltas_total: u64,
    /// Rolling completed cycles per minute (last <=30 cycles).
    pub cycles_per_min: f64,
    /// Rolling deltas per minute (last <=30 cycles).
    pub deltas_per_min: f64,
    /// Cumulative scrape errors since process start.
    pub errors_total: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamTickFrame {
    pub kind: &'static str,
    pub seq: u64,
    pub book: String,
    pub sport: String,
    pub league: String,
    pub event_id: String,
    pub event_name: String,
    pub market_id: String,
    pub market_family: String,
    pub period: String,
    pub selection_id: String,
    pub selection_raw: String,
    pub subject: String,
    pub handicap: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prev_decimal: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prev_american: Option<i32>,
    pub k: i64,
    pub tick: StoredTick,
}

/// Spool line for a first-seen contract: same JSON shape as `StreamTickFrame`, borrowed from the offer, so
/// spooling ~1.4 M opens after a restart does not clone ~20 strings for each of them.
#[derive(Serialize)]
struct OpenFrame<'a> {
    kind: &'static str,
    seq: u64,
    book: &'a str,
    sport: &'a str,
    league: &'a str,
    event_id: &'a str,
    event_name: &'a str,
    market_id: &'a str,
    market_family: &'a str,
    period: &'a str,
    selection_id: &'a str,
    selection_raw: &'a str,
    subject: &'a str,
    handicap: Option<f64>,
    k: i64,
    tick: StoredTick,
}

fn tick_of(o: &CanonicalOffer) -> StoredTick {
    StoredTick {
        t: o.observed_at_ms,
        a: o.price_american,
        d: o.price_decimal as f32,
        l: o.handicap.map(|v| v as f32),
        lim: o.limit_usd.map(|v| v as f32),
        s: 'A',
    }
}

pub fn open_frame_json(o: &CanonicalOffer, seq: u64) -> Result<String, serde_json::Error> {
    serde_json::to_string(&OpenFrame {
        kind: "tick",
        seq,
        book: &o.book,
        sport: &o.sport,
        league: &o.league,
        event_id: &o.event_id_raw,
        event_name: &o.event_name,
        market_id: &o.market_id_raw,
        market_family: &o.canonical_market_family,
        period: &o.period,
        selection_id: &o.selection_id_raw,
        selection_raw: &o.selection_raw,
        subject: &o.subject,
        handicap: o.handicap,
        k: contract_storage_hash(o) as i64,
        tick: tick_of(o),
    })
}

/// Last archived price of a contract that already has a row in today's archive (from a previous run).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KnownContract {
    pub t: i64,
    pub d: f32,
    pub a: Option<i32>,
}

/// `known_contracts.bin`: 24-byte little-endian records `k: i64, t: i64, d: f32, a: i32 (0 = none)`,
/// written by Space #3's archiver before it starts this process. Truncated tails are ignored.
pub fn parse_known_contracts(bytes: &[u8]) -> HashMap<u64, KnownContract> {
    let mut out = HashMap::with_capacity(bytes.len() / 24);
    for r in bytes.chunks_exact(24) {
        let i64_at = |i: usize| i64::from_le_bytes(r[i..i + 8].try_into().unwrap());
        let a = i32::from_le_bytes(r[20..24].try_into().unwrap());
        out.insert(
            i64_at(0) as u64,
            KnownContract {
                t: i64_at(8),
                d: f32::from_le_bytes(r[16..20].try_into().unwrap()),
                a: if a == 0 { None } else { Some(a) },
            },
        );
    }
    out
}

#[derive(Debug, Default)]
pub struct SeriesQuery {
    pub book: Option<String>,
    pub event_id: Option<String>,
    pub market_id: Option<String>,
    pub selection_id: Option<String>,
    pub event: Option<String>,
    pub market: Option<String>,
    pub selection: Option<String>,
    pub line: Option<f64>,
}

fn norm_match(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn market_family_alias(s: &str) -> String {
    let n = norm_match(s);
    match n.as_str() {
        "ml" | "h2h" | "moneyline" | "moneyline2way" | "moneyline3way" => "moneyline".to_string(),
        "spread" | "spreads" | "pointspread" | "handicap" | "puckline" | "runline" | "altspread" | "altspreads" => {
            "spread".to_string()
        }
        "total" | "totals" | "totalpoints" | "totalgoals" | "totalruns" | "overunder" | "alttotal" | "alttotals" => {
            "total".to_string()
        }
        other => other.to_string(),
    }
}

/// FNV-1a 64-bit contract hash key (8 bytes instead of ~70-byte String key across 1.5M contracts!).
fn contract_storage_hash(o: &CanonicalOffer) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    let mix = |h: &mut u64, bytes: &[u8]| {
        for &b in bytes {
            *h ^= b as u64;
            *h = h.wrapping_mul(0x100000001b3);
        }
        *h ^= 0xff;
        *h = h.wrapping_mul(0x100000001b3);
    };
    mix(&mut h, o.book.as_bytes());
    mix(&mut h, o.market_id_raw.as_bytes());
    let sel_tok = if !o.selection_id_raw.is_empty() {
        o.selection_id_raw.as_bytes()
    } else {
        o.selection_raw.as_bytes()
    };
    mix(&mut h, sel_tok);
    if let Some(hcp) = o.handicap {
        mix(&mut h, &((hcp * 1000.0).round() as i64).to_le_bytes());
    }
    h
}

const STALE_CONTRACT_TTL_MS: i64 = 6 * 3600 * 1000;

#[derive(Debug, Default)]
pub struct DeltaTracker {
    intern_str: HashMap<String, Arc<str>>,
    event_lookup: HashMap<String, u32>,
    events: Vec<EventMeta>,
    /// Unlimited server-side per-contract delta ledger (compact 8-byte key, normalized EventMeta).
    pub series_by_key: HashMap<u64, CompactContractSeries>,
    /// Latest cycle heartbeat timestamp (ms) per book.
    pub last_heartbeat_ms_by_book: HashMap<String, i64>,
    pub total_deltas_emitted: usize,
    pub total_price_deltas: usize,
    pub total_major_limit_deltas: usize,
    pub total_limit_raise_steam_signals: usize,
    pub total_compressed_delta_bytes: usize,
    pub recent_deltas: VecDeque<PriceDelta>,
    pub recent_deltas_by_book: HashMap<String, VecDeque<PriceDelta>>,
    pub recent_steam: VecDeque<PriceDelta>,
    /// Cumulative deltas emitted per book (same units as `total_deltas_emitted`).
    pub deltas_by_book: HashMap<String, u64>,
    /// Observations older than the newest stored tick of the same contract (e.g. FanDuel's deep lane
    /// ingesting a page fetched before the Tier-0 lane's newer price). Skipped: they would store ticks
    /// out of time order and emit a fake revert delta. Counted so the skip is never silent.
    pub stale_out_of_order_skipped: u64,
    /// Contracts already archived today by a previous run. Their open is not spooled again: an unchanged
    /// price continues the old tick, a changed one is emitted as the real move that happened while down.
    pub known_contracts: HashMap<u64, KnownContract>,
    pub opens_spooled: u64,
    pub opens_already_archived: u64,
    pub moves_while_down: u64,
    stored_ticks: usize,
    first_ingest_ms: i64,
    next_seq: u64,
    ingest_calls: u64,
}

const KNOWN_CONTRACTS_KEEP_MS: i64 = 2 * 3600 * 1000;

fn book_matches(query_book: &str, ev_book: &str) -> bool {
    if ev_book.eq_ignore_ascii_case(query_book) {
        return true;
    }
    query_book.eq_ignore_ascii_case("betrivers") && ev_book.to_ascii_lowercase().starts_with("betrivers_")
}

impl DeltaTracker {
    fn intern(&mut self, s: &str) -> Arc<str> {
        if let Some(existing) = self.intern_str.get(s) {
            return existing.clone();
        }
        let arc: Arc<str> = Arc::from(s);
        self.intern_str.insert(s.to_string(), arc.clone());
        arc
    }

    fn intern_event(&mut self, o: &CanonicalOffer) -> u32 {
        let ev_key = format!("{}|{}", o.book, o.event_id_raw);
        if let Some(&idx) = self.event_lookup.get(&ev_key) {
            return idx;
        }
        let idx = self.events.len() as u32;
        let meta = EventMeta {
            book: self.intern(&o.book),
            sport: self.intern(&o.sport),
            league: self.intern(&o.league),
            event_id: Arc::from(o.event_id_raw.as_str()),
            event_name: Arc::from(o.event_name.as_str()),
            away_team: Arc::from(o.away_team.as_str()),
            home_team: Arc::from(o.home_team.as_str()),
            canonical_event_key: Arc::from(o.canonical_event_key.as_str()),
        };
        self.events.push(meta);
        self.event_lookup.insert(ev_key, idx);
        idx
    }

    pub fn ingest(&mut self, offers: &[CanonicalOffer]) -> Vec<PriceDelta> {
        self.ingest_inner(offers, false).0
    }

    /// Ingests offers and returns `(changed_deltas, opens)`.
    /// - `changed_deltas`: real price/line/limit moves (live WS + archive).
    /// - `opens`: `(seq, index into offers)` of contracts seen for the first time today (archive only, so a
    ///   static price still has its opening row without flooding the live tape).
    pub fn ingest_with_opens(&mut self, offers: &[CanonicalOffer]) -> (Vec<PriceDelta>, Vec<(u64, u32)>) {
        self.ingest_inner(offers, true)
    }

    fn ingest_inner(&mut self, offers: &[CanonicalOffer], emit_opens: bool) -> (Vec<PriceDelta>, Vec<(u64, u32)>) {
        let mut changed: Vec<PriceDelta> = Vec::new();
        let mut opens: Vec<(u64, u32)> = Vec::new();
        let mut latest_ms: i64 = 0;

        for (idx, o) in offers.iter().enumerate() {
            if o.observed_at_ms > latest_ms {
                latest_ms = o.observed_at_ms;
            }
            let key = contract_storage_hash(o);
            let tick = tick_of(o);
            self.last_heartbeat_ms_by_book
                .entry(o.book.clone())
                .and_modify(|ts| {
                    if o.observed_at_ms > *ts {
                        *ts = o.observed_at_ms;
                    }
                })
                .or_insert(o.observed_at_ms);

            if let Some(series) = self.series_by_key.get_mut(&key) {
                let prev = series.ticks.last().copied();
                if let Some(prev_tick) = prev {
                    if o.observed_at_ms < prev_tick.t {
                        // Older than what we already store for this contract: a slower lane's page.
                        self.stale_out_of_order_skipped += 1;
                        continue;
                    }
                }
                if o.observed_at_ms > series.last_seen_ms {
                    series.last_seen_ms = o.observed_at_ms;
                }
                if let Some(prev_tick) = prev {
                    let prev_dec = prev_tick.d as f64;
                    let prev_lim = prev_tick.lim.map(|v| v as f64);
                    let prev_hcp = prev_tick.l.map(|v| v as f64);

                    let price_changed = (o.price_decimal - prev_dec).abs() > 1e-4;
                    let line_changed = match (prev_hcp, o.handicap) {
                        (Some(a), Some(b)) => (a - b).abs() > 1e-4,
                        (None, None) => false,
                        _ => true,
                    };
                    let major_limit_changed = match (prev_lim, o.limit_usd) {
                        (Some(a), Some(b)) => {
                            let diff = (b - a).abs();
                            let ratio = if a > 1.0 { b / a } else { 2.0 };
                            diff >= 250.0 && (ratio >= 1.5 || ratio <= 0.67)
                        }
                        _ => false,
                    };

                    if price_changed || line_changed || major_limit_changed {
                        let limit_steam = match (prev_lim, o.limit_usd) {
                            (Some(a), Some(b)) => b >= 500.0 && b >= a * 1.5 && o.price_decimal < prev_dec,
                            _ => false,
                        };
                        series.ticks.push(tick);
                        self.stored_ticks += 1;
                        if price_changed {
                            self.total_price_deltas += 1;
                        }
                        if major_limit_changed {
                            self.total_major_limit_deltas += 1;
                        }
                        if limit_steam {
                            self.total_limit_raise_steam_signals += 1;
                        }
                        self.next_seq += 1;
                        *self.deltas_by_book.entry(o.book.clone()).or_insert(0) += 1;
                        let delta = make_delta(o, self.next_seq, key, Some(prev_dec), prev_lim, limit_steam);
                        self.recent_deltas.push_front(delta.clone());
                        if self.recent_deltas.len() > 200 {
                            self.recent_deltas.pop_back();
                        }
                        let bk_q = self.recent_deltas_by_book.entry(delta.book.clone()).or_default();
                        bk_q.push_front(delta.clone());
                        if bk_q.len() > 120 {
                            bk_q.pop_back();
                        }
                        if limit_steam {
                            self.recent_steam.push_front(delta.clone());
                            if self.recent_steam.len() > 100 {
                                self.recent_steam.pop_back();
                            }
                        }
                        changed.push(delta);
                    }
                }
            } else {
                let ev_idx = self.intern_event(o);
                let fam_arc = self.intern(&o.canonical_market_family);
                let per_arc = self.intern(&o.period);
                let known = if emit_opens { self.known_contracts.remove(&key) } else { None };
                let moved = known.map_or(false, |k| (o.price_decimal - k.d as f64).abs() > 1e-4);
                let mut ticks = Vec::with_capacity(1);
                if let Some(k) = known {
                    ticks.push(StoredTick { t: k.t.min(tick.t), a: k.a, d: k.d, lim: None, ..tick });
                }
                if known.is_none() || moved {
                    ticks.push(tick);
                }
                self.stored_ticks += ticks.len();
                self.series_by_key.insert(
                    key,
                    CompactContractSeries {
                        event_idx: ev_idx,
                        market_id: o.market_id_raw.as_str().into(),
                        market_family: fam_arc,
                        period: per_arc,
                        selection_id: o.selection_id_raw.as_str().into(),
                        selection_raw: o.selection_raw.as_str().into(),
                        subject: o.subject.as_str().into(),
                        handicap: o.handicap.map(|v| v as f32),
                        last_seen_ms: o.observed_at_ms,
                        ticks,
                    },
                );
                match known {
                    Some(k) if moved => {
                        self.next_seq += 1;
                        self.moves_while_down += 1;
                        self.total_price_deltas += 1;
                        *self.deltas_by_book.entry(o.book.clone()).or_insert(0) += 1;
                        changed.push(make_delta(o, self.next_seq, key, Some(k.d as f64), None, false));
                    }
                    Some(_) => self.opens_already_archived += 1,
                    None if emit_opens => {
                        self.next_seq += 1;
                        self.opens_spooled += 1;
                        opens.push((self.next_seq, idx as u32));
                    }
                    None => {}
                }
            }
        }

        if self.first_ingest_ms == 0 {
            self.first_ingest_ms = latest_ms;
        }
        self.ingest_calls += 1;
        // Periodically prune expired contracts (>6h unseen; already flushed to Hub Parquet archive)
        if self.ingest_calls % 500 == 0 && latest_ms > STALE_CONTRACT_TTL_MS {
            let cutoff = latest_ms - STALE_CONTRACT_TTL_MS;
            self.series_by_key.retain(|_, s| s.last_seen_ms >= cutoff);
            self.stored_ticks = self.series_by_key.values().map(|s| s.ticks.len()).sum();
            if !self.known_contracts.is_empty() && latest_ms - self.first_ingest_ms > KNOWN_CONTRACTS_KEEP_MS {
                self.known_contracts = HashMap::new(); // leftovers: contracts that never came back
            }
        }

        if !changed.is_empty() {
            self.total_deltas_emitted += changed.len();
            if !emit_opens {
                // Only the --soak report reads this size; the daemon skips the JSON + gzip work.
                if let Ok(gz) = compress_deltas_gzip(&changed) {
                    self.total_compressed_delta_bytes += gz.len();
                }
            }
        }
        (changed, opens)
    }

    pub fn events_len(&self) -> usize {
        self.events.len()
    }

    pub fn total_stored_ticks(&self) -> usize {
        self.stored_ticks
    }

    fn materialize_view(&self, s: &CompactContractSeries) -> ContractSeriesView {
        let ev = &self.events[s.event_idx as usize];
        ContractSeriesView {
            book: ev.book.to_string(),
            sport: ev.sport.to_string(),
            league: ev.league.to_string(),
            event_id: ev.event_id.to_string(),
            event_name: ev.event_name.to_string(),
            away_team: ev.away_team.to_string(),
            home_team: ev.home_team.to_string(),
            market_id: s.market_id.to_string(),
            market_family: s.market_family.to_string(),
            period: s.period.to_string(),
            selection_id: s.selection_id.to_string(),
            selection_raw: s.selection_raw.to_string(),
            subject: s.subject.to_string(),
            handicap: s.handicap.map(|v| (v as f64 * 1000.0).round() / 1000.0),
            canonical_event_key: ev.canonical_event_key.to_string(),
            last_seen_ms: s.last_seen_ms,
            ticks: s.ticks.clone(),
        }
    }

    /// Queries the unlimited server-side delta ledger by exact native IDs first,
    /// falling back to normalized `(book, event, market_family, selection, line)` matching.
    pub fn query_series(&self, q: &SeriesQuery) -> Vec<ContractSeriesView> {
        let q_book = q.book.as_deref().map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
        let q_ev_id = q.event_id.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let q_mkt_id = q.market_id.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let q_sel_id = q.selection_id.as_deref().map(str::trim).filter(|s| !s.is_empty());

        // 1. Exact native triple match (fastest & 100% unambiguous)
        if let (Some(mid), Some(sid)) = (q_mkt_id, q_sel_id) {
            let exact: Vec<ContractSeriesView> = self
                .series_by_key
                .values()
                .filter(|s| {
                    let ev = &self.events[s.event_idx as usize];
                    q_book.as_deref().map_or(true, |b| book_matches(b, ev.book.as_ref()))
                        && s.market_id.as_ref() == mid
                        && (s.selection_id.as_ref() == sid || s.selection_raw.eq_ignore_ascii_case(sid))
                        && q_ev_id.map_or(true, |eid| ev.event_id.as_ref() == eid)
                })
                .map(|s| self.materialize_view(s))
                .collect();
            if !exact.is_empty() {
                return exact;
            }
        }

        // 2. Normalized contract match (supports multi-book & cross-state AZ/NJ matching)
        let q_ev_norm = q.event.as_deref().map(norm_match).filter(|s| !s.is_empty());
        let q_ev_parts: Vec<String> = q
            .event
            .as_deref()
            .unwrap_or("")
            .split(|c| c == '@' || c == '|')
            .flat_map(|chunk| chunk.split(" vs "))
            .map(norm_match)
            .filter(|p| p.len() >= 3)
            .collect();
        let q_mkt_alias = q.market.as_deref().map(market_family_alias).filter(|s| !s.is_empty());
        let q_sel_norm = q.selection.as_deref().map(norm_match).filter(|s| !s.is_empty());

        self.series_by_key
            .values()
            .filter(|s| {
                let ev = &self.events[s.event_idx as usize];
                if let Some(ref b) = q_book {
                    if !book_matches(b, ev.book.as_ref()) {
                        return false;
                    }
                }
                if let Some(eid) = q_ev_id {
                    if ev.event_id.as_ref() != eid && q_ev_norm.is_none() {
                        return false;
                    }
                }
                if let Some(ref evn) = q_ev_norm {
                    let s_ev = norm_match(&ev.event_name);
                    let s_away = norm_match(&ev.away_team);
                    let s_home = norm_match(&ev.home_team);
                    let direct = s_ev == *evn || s_ev.contains(evn) || evn.contains(&s_ev);
                    let parts_ok = q_ev_parts.len() >= 2
                        && q_ev_parts.iter().all(|p| {
                            s_ev.contains(p)
                                || (!s_away.is_empty() && (s_away.contains(p) || p.contains(&s_away)))
                                || (!s_home.is_empty() && (s_home.contains(p) || p.contains(&s_home)))
                        });
                    if !direct && !parts_ok {
                        return false;
                    }
                }
                if let Some(ref m_alias) = q_mkt_alias {
                    let s_fam = market_family_alias(&s.market_family);
                    if s_fam != *m_alias && !s_fam.contains(m_alias) {
                        return false;
                    }
                }
                if let Some(ref seln) = q_sel_norm {
                    let s_sel = norm_match(&s.selection_raw);
                    let s_sub = norm_match(&s.subject);
                    let ok = s_sel == *seln
                        || s_sub == *seln
                        || (!s_sel.is_empty() && (s_sel.contains(seln) || seln.contains(&s_sel)))
                        || (!s_sub.is_empty() && (s_sub.contains(seln) || seln.contains(&s_sub)));
                    if !ok {
                        return false;
                    }
                }
                if let Some(ql) = q.line {
                    match s.handicap {
                        Some(sl) if ((sl as f64) - ql).abs() < 1e-3 => {}
                        _ => return false,
                    }
                }
                true
            })
            .map(|s| self.materialize_view(s))
            .collect()
    }
}

fn make_delta(
    o: &CanonicalOffer,
    seq: u64,
    key: u64,
    prev_decimal: Option<f64>,
    prev_limit_usd: Option<f64>,
    limit_steam: bool,
) -> PriceDelta {
    PriceDelta {
        seq,
        book: o.book.clone(),
        sport: o.sport.clone(),
        league: o.league.clone(),
        event_id: o.event_id_raw.clone(),
        event_name: o.event_name.clone(),
        market_id: o.market_id_raw.clone(),
        market_family: o.canonical_market_family.clone(),
        period: o.period.clone(),
        selection_id: o.selection_id_raw.clone(),
        selection_raw: o.selection_raw.clone(),
        subject: o.subject.clone(),
        predicate: o.canonical_predicate.clone(),
        handicap: o.handicap,
        canonical_offer_key: o.canonical_offer_key(),
        prev_decimal,
        new_decimal: o.price_decimal,
        new_american: o.price_american,
        prev_limit_usd,
        new_limit_usd: o.limit_usd,
        limit_raised_odds_shortened: limit_steam,
        observed_at_ms: o.observed_at_ms,
        k: key as i64,
    }
}

pub fn delta_to_stream_frame(d: &PriceDelta) -> StreamTickFrame {
    let prev_am = d.prev_decimal.and_then(|dec| {
        if dec >= 2.0 {
            Some(((dec - 1.0) * 100.0).round() as i32)
        } else if dec > 1.0001 {
            Some((-100.0 / (dec - 1.0)).round() as i32)
        } else {
            None
        }
    });
    StreamTickFrame {
        kind: "tick",
        seq: d.seq,
        book: d.book.clone(),
        sport: d.sport.clone(),
        league: d.league.clone(),
        event_id: d.event_id.clone(),
        event_name: d.event_name.clone(),
        market_id: d.market_id.clone(),
        market_family: d.market_family.clone(),
        period: d.period.clone(),
        selection_id: d.selection_id.clone(),
        selection_raw: d.selection_raw.clone(),
        subject: d.subject.clone(),
        handicap: d.handicap,
        prev_decimal: d.prev_decimal,
        prev_american: prev_am,
        k: d.k,
        tick: StoredTick {
            t: d.observed_at_ms,
            a: d.new_american,
            d: d.new_decimal as f32,
            l: d.handicap.map(|v| v as f32),
            lim: d.new_limit_usd.map(|v| v as f32),
            s: 'A',
        },
    }
}

pub fn compress_deltas_gzip(deltas: &[PriceDelta]) -> Result<Vec<u8>, std::io::Error> {
    let json_bytes = serde_json::to_vec(deltas).unwrap_or_default();
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&json_bytes)?;
    enc.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rosetta::CanonicalOffer;

    fn sample_offer(dec: f64, lim: Option<f64>, ts: i64) -> CanonicalOffer {
        CanonicalOffer {
            book: "matchbook".to_string(),
            sport: "football".to_string(),
            league: "NFL".to_string(),
            event_id_raw: "100".to_string(),
            event_name: "Seattle Seahawks @ Philadelphia Eagles".to_string(),
            away_team: "Seattle Seahawks".to_string(),
            home_team: "Philadelphia Eagles".to_string(),
            start_time_utc: "2026-12-15T00:00:00Z".to_string(),
            is_live: false,
            market_id_raw: "m1".to_string(),
            raw_market_type: "ML".to_string(),
            raw_market_name: "Moneyline".to_string(),
            canonical_event_key: "football:2026-12-15:seattle_seahawks|philadelphia_eagles".to_string(),
            canonical_market_family: "moneyline".to_string(),
            period: "full_game".to_string(),
            subject: "seattle_seahawks".to_string(),
            canonical_predicate: "SEL:seattle_seahawks".to_string(),
            equiv_mode: "exact".to_string(),
            settlement_rule: "incl_ot".to_string(),
            selection_raw: "Seattle Seahawks".to_string(),
            selection_id_raw: "sel_a".to_string(),
            handicap: None,
            price_decimal: dec,
            price_american: Some(-110),
            limit_usd: lim,
            observed_at_ms: ts,
        }
    }

    #[test]
    fn filters_small_1_dollar_depth_flicker_but_catches_limit_raise_steam() {
        let mut tr = DeltaTracker::default();
        assert!(tr.ingest(&[sample_offer(1.95, Some(200.0), 1000)]).is_empty());
        // $1 depth flicker with unchanged price -> filtered out!
        assert!(tr.ingest(&[sample_offer(1.95, Some(201.0), 2000)]).is_empty());
        // Limit jumps $200 -> $1,000 AND odds shorten 1.95 -> 1.85 -> emits sharp limit steam!
        let d = tr.ingest(&[sample_offer(1.85, Some(1000.0), 3000)]);
        assert_eq!(d.len(), 1);
        assert!(d[0].limit_raised_odds_shortened);
        assert_eq!(tr.total_limit_raise_steam_signals, 1);
        // Unlimited backend series ledger stores initial tick + delta (2 ticks total)
        let exact = tr.query_series(&SeriesQuery {
            book: Some("matchbook".to_string()),
            market_id: Some("m1".to_string()),
            selection_id: Some("sel_a".to_string()),
            ..Default::default()
        });
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].ticks.len(), 2);
        assert_eq!(exact[0].last_seen_ms, 3000);
        // Fuzzy lookup by matchup + market + selection also finds the exact series
        let fuzzy = tr.query_series(&SeriesQuery {
            book: Some("matchbook".to_string()),
            event: Some("Seattle Seahawks @ Philadelphia Eagles".to_string()),
            market: Some("Moneyline".to_string()),
            selection: Some("Seattle Seahawks".to_string()),
            ..Default::default()
        });
        assert_eq!(fuzzy.len(), 1);
        assert_eq!(fuzzy[0].ticks.len(), 2);
    }

    #[test]
    fn older_lane_observation_never_stores_out_of_order_or_fake_revert() {
        let mut tr = DeltaTracker::default();
        assert!(tr.ingest(&[sample_offer(1.30, None, 1_000)]).is_empty());
        // Fast lane at t=3000 moves the price -> one real delta, seq 1.
        let d1 = tr.ingest(&[sample_offer(1.33, None, 3_000)]);
        assert_eq!(d1.len(), 1);
        assert_eq!(d1[0].seq, 1);
        assert_eq!(d1[0].league, "NFL");
        // Slow lane delivers a page observed at t=2000 with the OLD price -> skipped, no revert delta.
        assert!(tr.ingest(&[sample_offer(1.30, None, 2_000)]).is_empty());
        assert_eq!(tr.stale_out_of_order_skipped, 1);
        // Equal timestamp is not stale.
        assert!(tr.ingest(&[sample_offer(1.33, None, 3_000)]).is_empty());
        // Next real move gets seq 2; per-book counter matches the global counter.
        let d2 = tr.ingest(&[sample_offer(1.40, None, 4_000)]);
        assert_eq!(d2.len(), 1);
        assert_eq!(d2[0].seq, 2);
        assert_eq!(tr.total_deltas_emitted, 2);
        assert_eq!(tr.deltas_by_book.get("matchbook").copied(), Some(2));
        let s = tr.query_series(&SeriesQuery {
            book: Some("matchbook".to_string()),
            market_id: Some("m1".to_string()),
            selection_id: Some("sel_a".to_string()),
            ..Default::default()
        });
        let ts: Vec<i64> = s[0].ticks.iter().map(|t| t.t).collect();
        assert_eq!(ts, vec![1_000, 3_000, 4_000]);
        assert_eq!(s[0].last_seen_ms, 4_000);
        let frame = delta_to_stream_frame(&d2[0]);
        assert_eq!(frame.seq, 2);
        assert_eq!(frame.league, "NFL");
    }

    #[test]
    fn ingest_with_opens_and_betrivers_skin_lookup() {
        let mut tr = DeltaTracker::default();
        let mut o = sample_offer(1.12, None, 1_000);
        o.book = "betrivers_az".to_string();
        let (d0, opens0) = tr.ingest_with_opens(&[o.clone()]);
        assert!(d0.is_empty());
        assert_eq!(opens0.len(), 1);
        assert_eq!(opens0[0], (1, 0));
        let mut o2 = o.clone();
        o2.price_decimal = 1.11;
        o2.observed_at_ms = 2_000;
        let (d1, opens1) = tr.ingest_with_opens(&[o2]);
        assert!(opens1.is_empty());
        assert_eq!(d1.len(), 1);
        assert_eq!(d1[0].seq, 2);
        let found = tr.query_series(&SeriesQuery {
            book: Some("betrivers".to_string()),
            market_id: Some("m1".to_string()),
            selection_id: Some("sel_a".to_string()),
            ..Default::default()
        });
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].book, "betrivers_az");
        assert_eq!(found[0].ticks.len(), 2);
    }

    #[test]
    fn restart_does_not_respool_opens_archived_today_and_reports_moves_made_while_down() {
        let mut first = DeltaTracker::default();
        let a = sample_offer(1.95, None, 1_000);
        let mut b = sample_offer(2.10, None, 1_000);
        b.selection_id_raw = "sel_b".to_string();
        let (_, opens) = first.ingest_with_opens(&[a.clone(), b.clone()]);
        assert_eq!(opens, vec![(1, 0), (2, 1)]);

        // What the archiver hands back: both contracts, same key as in the spooled line.
        let mut bin: Vec<u8> = Vec::new();
        for o in [&a, &b] {
            let line: serde_json::Value = serde_json::from_str(&open_frame_json(o, 1).unwrap()).unwrap();
            assert!(line.get("prev_decimal").is_none());
            bin.extend(line["k"].as_i64().unwrap().to_le_bytes());
            bin.extend(line["tick"]["t"].as_i64().unwrap().to_le_bytes());
            bin.extend((line["tick"]["d"].as_f64().unwrap() as f32).to_le_bytes());
            bin.extend((-110i32).to_le_bytes());
        }
        bin.push(7); // truncated tail
        let mut tr = DeltaTracker { known_contracts: parse_known_contracts(&bin), ..Default::default() };
        assert_eq!(tr.known_contracts.len(), 2);

        let a2 = sample_offer(1.95, None, 90_000);
        let mut b2 = b.clone();
        b2.price_decimal = 2.30;
        b2.observed_at_ms = 90_000;
        let mut c = sample_offer(1.50, None, 90_000);
        c.selection_id_raw = "sel_c".to_string();
        let (moves, opens) = tr.ingest_with_opens(&[a2, b2, c]);
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].selection_id, "sel_b");
        assert!((moves[0].prev_decimal.unwrap() - 2.10).abs() < 1e-4);
        assert_eq!(moves[0].seq, 1);
        assert_eq!(opens, vec![(2, 2)]); // only the contract nobody archived yet; seq stays contiguous
        assert_eq!((tr.opens_already_archived, tr.moves_while_down, tr.opens_spooled), (1, 1, 1));
        assert!(tr.known_contracts.is_empty());
        assert_eq!(tr.total_stored_ticks(), 4);
        let q = |sid: &str| SeriesQuery {
            market_id: Some("m1".to_string()),
            selection_id: Some(sid.to_string()),
            ..Default::default()
        };
        // The unchanged contract keeps its original time instead of looking opened at the restart.
        assert_eq!(tr.query_series(&q("sel_a"))[0].ticks.iter().map(|t| t.t).collect::<Vec<_>>(), vec![1_000]);
        assert_eq!(tr.query_series(&q("sel_b"))[0].ticks.iter().map(|t| t.t).collect::<Vec<_>>(), vec![1_000, 90_000]);
    }
}
