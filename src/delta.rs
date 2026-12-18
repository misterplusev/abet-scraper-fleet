//! Compact In-Memory Delta-Only Emitter + Unlimited Server-Side Contract Tick Ledger (Rust).
//!
//! Two distinct layers (TradingView model on 16 GB Space #3 RAM):
//!   1. **Delta Storage Ledger (`series_by_key`)**:
//!      - Records the first-seen tick AND every subsequent price, line, or major limit delta
//!        for EVERY contract with ZERO artificial 80-tick cap (`~40 bytes/tick` -> 1M ticks ~ 40 MB).
//!      - Indexed by `(book, market_id_raw, selection_id_raw/selection_raw, handicap)` AND
//!        queryable by native IDs (`event_id`, `market_id`, `selection_id`) or normalized
//!        `(book, event, market_family, selection, line)` so any chart hydrates instantly.
//!   2. **Live Telemetry Broadcast (`PriceDelta` + `BookHeartbeat`)**:
//!      - Always emits real price changes (`|Δdecimal| > 0.0001`), line moves, or major limit jumps
//!        (`|Δlimit| >= $250` AND ratio `>= 1.5x` or `<= 0.67x`) onto the real-time broadcast bus.
//!      - Emits compact per-book `BookHeartbeat` frames on every completed scrape cycle so
//!        WebSocket-connected charts advance their live ray smoothly with zero browser polling.

use std::collections::{HashMap, VecDeque};
use std::io::Write;

use flate2::{write::GzEncoder, Compression};
use serde::Serialize;

use crate::rosetta::CanonicalOffer;

#[derive(Debug, Clone, Serialize)]
pub struct StoredTick {
    /// Observed timestamp in epoch milliseconds.
    pub t: i64,
    /// American odds (None when suspended/withdrawn).
    pub a: Option<i32>,
    /// Decimal odds.
    pub d: f64,
    /// Point/handicap line when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub l: Option<f64>,
    /// Max bet limit USD when published.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lim: Option<f64>,
    /// 'A' = active, 'S' = suspended/withdrawn.
    pub s: char,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContractSeries {
    pub book: String,
    pub sport: String,
    pub league: String,
    pub event_id: String,
    pub event_name: String,
    pub away_team: String,
    pub home_team: String,
    pub market_id: String,
    pub market_family: String,
    pub raw_market_name: String,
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
    pub book: String,
    pub sport: String,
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
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamTickFrame {
    pub kind: &'static str,
    pub book: String,
    pub sport: String,
    pub event_id: String,
    pub event_name: String,
    pub market_id: String,
    pub market_family: String,
    pub period: String,
    pub selection_id: String,
    pub selection_raw: String,
    pub subject: String,
    pub handicap: Option<f64>,
    pub tick: StoredTick,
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

fn contract_storage_key(o: &CanonicalOffer) -> String {
    let sel_tok = if !o.selection_id_raw.is_empty() {
        o.selection_id_raw.as_str()
    } else {
        o.selection_raw.as_str()
    };
    format!("{}|{}|{}|{:?}", o.book, o.market_id_raw, sel_tok, o.handicap)
}

#[derive(Debug, Default)]
pub struct DeltaTracker {
    state: HashMap<String, (f64, Option<f64>, Option<f64>)>,
    /// Unlimited server-side per-contract delta ledger (16 GB Space #3 RAM).
    pub series_by_key: HashMap<String, ContractSeries>,
    /// Latest cycle heartbeat timestamp (ms) per book.
    pub last_heartbeat_ms_by_book: HashMap<String, i64>,
    pub total_deltas_emitted: usize,
    pub total_price_deltas: usize,
    pub total_major_limit_deltas: usize,
    pub total_limit_raise_steam_signals: usize,
    pub total_compressed_delta_bytes: usize,
    pub recent_deltas: VecDeque<PriceDelta>,
    pub recent_steam: VecDeque<PriceDelta>,
}

impl DeltaTracker {
    pub fn ingest(&mut self, offers: &[CanonicalOffer]) -> Vec<PriceDelta> {
        let mut changed: Vec<PriceDelta> = Vec::new();
        for o in offers {
            let key = contract_storage_key(o);
            let tick = StoredTick {
                t: o.observed_at_ms,
                a: o.price_american,
                d: o.price_decimal,
                l: o.handicap,
                lim: o.limit_usd,
                s: 'A',
            };
            self.last_heartbeat_ms_by_book
                .entry(o.book.clone())
                .and_modify(|ts| {
                    if o.observed_at_ms > *ts {
                        *ts = o.observed_at_ms;
                    }
                })
                .or_insert(o.observed_at_ms);

            match self.state.get(&key).copied() {
                None => {
                    self.state.insert(key.clone(), (o.price_decimal, o.limit_usd, o.handicap));
                    self.series_by_key.insert(
                        key,
                        ContractSeries {
                            book: o.book.clone(),
                            sport: o.sport.clone(),
                            league: o.league.clone(),
                            event_id: o.event_id_raw.clone(),
                            event_name: o.event_name.clone(),
                            away_team: o.away_team.clone(),
                            home_team: o.home_team.clone(),
                            market_id: o.market_id_raw.clone(),
                            market_family: o.canonical_market_family.clone(),
                            raw_market_name: o.raw_market_name.clone(),
                            period: o.period.clone(),
                            selection_id: o.selection_id_raw.clone(),
                            selection_raw: o.selection_raw.clone(),
                            subject: o.subject.clone(),
                            handicap: o.handicap,
                            canonical_event_key: o.canonical_event_key.clone(),
                            last_seen_ms: o.observed_at_ms,
                            ticks: vec![tick],
                        },
                    );
                }
                Some((prev_dec, prev_lim, prev_hcp)) => {
                    if let Some(series) = self.series_by_key.get_mut(&key) {
                        series.last_seen_ms = o.observed_at_ms;
                    }
                    let price_changed = (o.price_decimal - prev_dec).abs() > 1e-4;
                    let line_changed = match (prev_hcp, o.handicap) {
                        (Some(a), Some(b)) => (a - b).abs() > 1e-6,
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
                        if price_changed {
                            self.total_price_deltas += 1;
                        }
                        if major_limit_changed {
                            self.total_major_limit_deltas += 1;
                        }
                        if limit_steam {
                            self.total_limit_raise_steam_signals += 1;
                        }
                        self.state.insert(key.clone(), (o.price_decimal, o.limit_usd, o.handicap));
                        if let Some(series) = self.series_by_key.get_mut(&key) {
                            series.ticks.push(tick);
                        }
                        let delta = PriceDelta {
                            book: o.book.clone(),
                            sport: o.sport.clone(),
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
                            prev_decimal: Some(prev_dec),
                            new_decimal: o.price_decimal,
                            new_american: o.price_american,
                            prev_limit_usd: prev_lim,
                            new_limit_usd: o.limit_usd,
                            limit_raised_odds_shortened: limit_steam,
                            observed_at_ms: o.observed_at_ms,
                        };
                        self.recent_deltas.push_front(delta.clone());
                        if self.recent_deltas.len() > 200 {
                            self.recent_deltas.pop_back();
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
            }
        }
        if !changed.is_empty() {
            self.total_deltas_emitted += changed.len();
            if let Ok(gz) = compress_deltas_gzip(&changed) {
                self.total_compressed_delta_bytes += gz.len();
            }
        }
        changed
    }

    pub fn total_stored_ticks(&self) -> usize {
        self.series_by_key.values().map(|s| s.ticks.len()).sum()
    }

    /// Queries the unlimited server-side delta ledger by exact native IDs first,
    /// falling back to normalized `(book, event, market_family, selection, line)` matching.
    pub fn query_series(&self, q: &SeriesQuery) -> Vec<&ContractSeries> {
        let q_book = q.book.as_deref().map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
        let q_ev_id = q.event_id.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let q_mkt_id = q.market_id.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let q_sel_id = q.selection_id.as_deref().map(str::trim).filter(|s| !s.is_empty());

        // 1. Exact native triple match (fastest & 100% unambiguous)
        if let (Some(mid), Some(sid)) = (q_mkt_id, q_sel_id) {
            let exact: Vec<&ContractSeries> = self
                .series_by_key
                .values()
                .filter(|s| {
                    q_book.as_deref().map_or(true, |b| s.book.eq_ignore_ascii_case(b))
                        && s.market_id == mid
                        && (s.selection_id == sid || s.selection_raw.eq_ignore_ascii_case(sid))
                        && q_ev_id.map_or(true, |eid| s.event_id == eid)
                })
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
                if let Some(ref b) = q_book {
                    if !s.book.eq_ignore_ascii_case(b) {
                        return false;
                    }
                }
                if let Some(eid) = q_ev_id {
                    if s.event_id != eid {
                        // Allow fallback to event name if event_id differs across books
                        if q_ev_norm.is_none() {
                            return false;
                        }
                    }
                }
                if let Some(ref evn) = q_ev_norm {
                    let s_ev = norm_match(&s.event_name);
                    let s_away = norm_match(&s.away_team);
                    let s_home = norm_match(&s.home_team);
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
                    let s_raw = market_family_alias(&s.raw_market_name);
                    if s_fam != *m_alias && s_raw != *m_alias && !s_fam.contains(m_alias) && !s_raw.contains(m_alias) {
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
                        Some(sl) if (sl - ql).abs() < 1e-4 => {}
                        _ => return false,
                    }
                }
                true
            })
            .collect()
    }
}

pub fn delta_to_stream_frame(d: &PriceDelta) -> StreamTickFrame {
    StreamTickFrame {
        kind: "tick",
        book: d.book.clone(),
        sport: d.sport.clone(),
        event_id: d.event_id.clone(),
        event_name: d.event_name.clone(),
        market_id: d.market_id.clone(),
        market_family: d.market_family.clone(),
        period: d.period.clone(),
        selection_id: d.selection_id.clone(),
        selection_raw: d.selection_raw.clone(),
        subject: d.subject.clone(),
        handicap: d.handicap,
        tick: StoredTick {
            t: d.observed_at_ms,
            a: d.new_american,
            d: d.new_decimal,
            l: d.handicap,
            lim: d.new_limit_usd,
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
}
