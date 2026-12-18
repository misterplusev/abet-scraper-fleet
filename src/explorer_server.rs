//! Lightweight Async HTTP Server for Cloud Daemon Mode (`0.0.0.0:$ABET_PROOF_PORT`, default `7860`).
//!
//! Routes:
//!   - `GET /`                    -> Interactive Bloomberg Market & Liquidity Explorer UI
//!   - `GET /api/snapshot`        -> Live reconciled JSON snapshot
//!   - `GET /api/steam`           -> Live sharp limit-raise steam & recent price deltas JSON
//!   - `GET /api/series?...`      -> Unlimited server-side per-contract delta history + live heartbeat
//!   - `GET /api/telemetry/stream`-> Zero-latency NDJSON live broadcast stream (delta ticks + book heartbeats)
//!   - `GET /health`              -> Lightweight HF Space health check JSON

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::Utc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

use crate::alloc_tune;
use crate::delta::{DeltaTracker, SeriesQuery};
use crate::delta_spool::DeltaSpool;
use crate::engines::{kambi::KAMBI_VERIFIED_SKINS, kambi_gate::kambi_gate, last_errors, BookTelemetry};
use crate::explorer_ui::{build_explorer_snapshot, render_explorer_html};
use crate::matrix::reconcile_books;
use crate::rosetta::CanonicalOffer;

/// Frames skipped by `/api/telemetry/stream` subscribers that lagged the broadcast ring (live view only;
/// the archive is fed by the lossless spool, not this bus).
pub static STREAM_LAGGED_FRAMES: AtomicU64 = AtomicU64::new(0);

/// Rolling per-book cycle statistics (last <=30 cycles) + cumulative counters.
#[derive(Default, Clone)]
pub struct BookRollingStats {
    /// (cycle end ms, deltas emitted by that cycle)
    window: VecDeque<(i64, u64)>,
    pub errors_total: u64,
    pub deltas_total: u64,
    pub zero_offer_cycles: u64,
    pub error_cycles: u64,
    /// Cycles in a row, up to now, without a single offer.
    pub empty_streak: u32,
}

impl BookRollingStats {
    pub fn record(&mut self, end_ms: i64, deltas: u64, errors: u64, offers: usize) {
        self.window.push_back((end_ms, deltas));
        while self.window.len() > 30 {
            self.window.pop_front();
        }
        self.errors_total += errors;
        self.deltas_total += deltas;
        if errors > 0 {
            self.error_cycles += 1;
        }
        if offers == 0 {
            self.zero_offer_cycles += 1;
            self.empty_streak += 1;
        } else {
            self.empty_streak = 0;
        }
    }

    fn span_ms(&self) -> Option<f64> {
        let (first, last) = (self.window.front()?.0, self.window.back()?.0);
        if self.window.len() < 2 || last <= first {
            return None;
        }
        Some((last - first) as f64)
    }

    pub fn cycles_per_min(&self) -> f64 {
        self.span_ms()
            .map(|s| (((self.window.len() - 1) as f64) * 60_000.0 / s * 100.0).round() / 100.0)
            .unwrap_or(0.0)
    }

    pub fn deltas_per_min(&self) -> f64 {
        self.span_ms()
            .map(|s| {
                let d: u64 = self.window.iter().skip(1).map(|(_, d)| *d).sum();
                ((d as f64) * 60_000.0 / s * 10.0).round() / 10.0
            })
            .unwrap_or(0.0)
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "cycles_per_min": self.cycles_per_min(),
            "deltas_per_min": self.deltas_per_min(),
            "deltas_total": self.deltas_total,
            "errors_total": self.errors_total,
            "error_cycles": self.error_cycles,
            "zero_offer_cycles": self.zero_offer_cycles,
        })
    }
}

/// One word per book for `/health`, so a momentary zero is not mistaken for a failure:
/// `ok`, `empty_now` (1-2 empty cycles), `failing` (3+ empty with errors), `no_markets` (3+ empty without errors),
/// `waiting` (no finished cycle yet), `refused` / `paused` (the Kambi pacer has stopped asking).
pub fn book_state(finished: bool, offers: usize, errors: usize, empty_streak: u32, blocked: Option<&'static str>) -> &'static str {
    match (finished, offers, blocked) {
        (true, 1.., _) => "ok",
        (_, _, Some(why)) => why,
        (false, _, None) => "waiting",
        (true, 0, None) if empty_streak < 3 => "empty_now",
        (true, 0, None) if errors > 0 => "failing",
        (true, 0, None) => "no_markets",
    }
}

#[derive(Default)]
pub struct LiveFleetStore {
    /// Every book that has an actor, so `/health` also lists the ones that have not reported yet.
    pub expected_books: BTreeSet<String>,
    /// Latest offers per book, shared (`Arc`) with the Hub publisher and `/api/snapshot`:
    /// one copy in RAM instead of one per consumer.
    pub offers_by_book: BTreeMap<String, Arc<Vec<CanonicalOffer>>>,
    pub telemetry_by_book: BTreeMap<String, BookTelemetry>,
    pub cycles_by_book: BTreeMap<String, u64>,
    pub book_stats: BTreeMap<String, BookRollingStats>,
    /// Secondary lanes (e.g. `fanduel:deep`) that feed the delta ledger but not `offers_by_book`.
    pub lane_telemetry: BTreeMap<String, BookTelemetry>,
    pub lane_stats: BTreeMap<String, BookRollingStats>,
}

fn http_response(status: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut out = Vec::with_capacity(header.len() + body.len());
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(body);
    out
}

fn url_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_query_params(raw_path: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some((_, qs)) = raw_path.split_once('?') else {
        return map;
    };
    for pair in qs.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(url_decode(k), url_decode(v));
    }
    map
}

pub async fn serve_explorer_http(
    port: u16,
    started_at: Instant,
    rss_fn: fn() -> f64,
    tracker: Arc<Mutex<DeltaTracker>>,
    store: Arc<Mutex<LiveFleetStore>>,
    telemetry_tx: broadcast::Sender<String>,
    spool: Option<DeltaSpool>,
) {
    let index_html = Arc::new(render_explorer_html(None, true).into_bytes());
    let Ok(listener) = TcpListener::bind(("0.0.0.0", port)).await else {
        eprintln!("[abet-scraper-fleet] Failed to bind HTTP explorer on port {port}");
        return;
    };

    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            continue;
        };
        let _ = sock.set_nodelay(true);
        let tr = tracker.clone();
        let st = store.clone();
        let html = index_html.clone();
        let tx = telemetry_tx.clone();
        let sp = spool.clone();
        let up_s = started_at.elapsed().as_secs();

        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req_line = std::str::from_utf8(&buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("GET / HTTP/1.1");
            let path = req_line.split_whitespace().nth(1).unwrap_or("/");
            let clean_path = path.split('?').next().unwrap_or("/");

            if clean_path == "/api/telemetry/stream" {
                let header = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nCache-Control: no-store\r\nX-Accel-Buffering: no\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n";
                if sock.write_all(header.as_bytes()).await.is_err() {
                    return;
                }
                let mut rx = tx.subscribe();
                let mut out = String::with_capacity(256 * 1024);
                loop {
                    match tokio::time::timeout(std::time::Duration::from_secs(20), rx.recv()).await {
                        Ok(Ok(line)) => {
                            // One socket write per drained batch (with TCP_NODELAY): two tiny writes per
                            // frame under Nagle + delayed ACK capped this bus at ~20-25 frames/s.
                            out.clear();
                            out.push_str(&line);
                            out.push('\n');
                            let mut n = 1usize;
                            while n < 2048 && out.len() < (2 << 20) {
                                match rx.try_recv() {
                                    Ok(l) => {
                                        out.push_str(&l);
                                        out.push('\n');
                                        n += 1;
                                    }
                                    Err(broadcast::error::TryRecvError::Lagged(k)) => {
                                        STREAM_LAGGED_FRAMES.fetch_add(k, Ordering::Relaxed);
                                    }
                                    Err(_) => break,
                                }
                            }
                            if sock.write_all(out.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                        Ok(Err(broadcast::error::RecvError::Lagged(n))) => {
                            STREAM_LAGGED_FRAMES.fetch_add(n, Ordering::Relaxed);
                            continue;
                        }
                        Ok(Err(broadcast::error::RecvError::Closed)) => break,
                        Err(_) => {
                            let ping = format!(
                                "{{\"kind\":\"ping\",\"ts_ms\":{}}}\n",
                                Utc::now().timestamp_millis()
                            );
                            if sock.write_all(ping.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                return;
            }

            let resp = match clean_path {
                "/" | "/index.html" => http_response("200 OK", "text/html; charset=utf-8", &html),
                "/api/series" => {
                    let params = parse_query_params(path);
                    let query = SeriesQuery {
                        book: params.get("book").cloned(),
                        event_id: params.get("event_id").cloned(),
                        market_id: params.get("market_id").cloned(),
                        selection_id: params.get("selection_id").cloned(),
                        event: params.get("event").cloned(),
                        market: params.get("market").cloned(),
                        selection: params.get("selection").cloned(),
                        line: params.get("line").and_then(|s| s.parse::<f64>().ok()),
                    };
                    let body = {
                        let t = tr.lock().unwrap();
                        let s = st.lock().unwrap();
                        let matched = t.query_series(&query);
                        let q_book = query.book.as_deref().map(|b| b.to_ascii_lowercase());
                        let matches_q = |k: &str, b: &str| {
                            k.eq_ignore_ascii_case(b) || (b == "betrivers" && k.to_ascii_lowercase().starts_with("betrivers_"))
                        };
                        let heartbeat_ms = q_book
                            .as_deref()
                            .and_then(|b| {
                                t.last_heartbeat_ms_by_book
                                    .iter()
                                    .filter(|(k, _)| matches_q(k, b))
                                    .map(|(_, &ts)| ts)
                                    .max()
                            })
                            .or_else(|| matched.iter().map(|m| m.last_seen_ms).max())
                            .unwrap_or(0);
                        let cycles = q_book
                            .as_deref()
                            .map(|b| {
                                s.cycles_by_book
                                    .iter()
                                    .filter(|(k, _)| matches_q(k, b))
                                    .map(|(_, &c)| c)
                                    .max()
                                    .unwrap_or(0)
                            })
                            .unwrap_or(0);
                        let book_offers = q_book
                            .as_deref()
                            .map(|b| {
                                s.telemetry_by_book
                                    .iter()
                                    .filter(|(k, _)| matches_q(k, b))
                                    .map(|(_, tel)| tel.total_offers)
                                    .sum()
                            })
                            .unwrap_or(0);
                        serde_json::json!({
                            "ok": true,
                            "source": "space3-rust-ledger",
                            "heartbeat_ms": heartbeat_ms,
                            "cycles": cycles,
                            "book_offers": book_offers,
                            "total_contracts_tracked": t.series_by_key.len(),
                            "total_ticks_stored": t.total_stored_ticks(),
                            "matched_count": matched.len(),
                            "series": matched,
                        })
                        .to_string()
                    };
                    http_response("200 OK", "application/json", body.as_bytes())
                }
                "/api/steam" => {
                    let params = parse_query_params(path);
                    let bk_filter = params.get("book").map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty() && s != "*");
                    let body = {
                        let t = tr.lock().unwrap();
                        let deltas: Vec<_> = match bk_filter.as_deref() {
                            Some(bk) => {
                                let mut out = Vec::new();
                                for (k, q) in &t.recent_deltas_by_book {
                                    if k == bk || k.starts_with(bk) {
                                        out.extend(q.iter().cloned());
                                    }
                                }
                                out.sort_by(|a, b| b.observed_at_ms.cmp(&a.observed_at_ms));
                                out.truncate(120);
                                out
                            }
                            None => t.recent_deltas.iter().cloned().collect(),
                        };
                        serde_json::json!({
                            "total_deltas_emitted": t.total_deltas_emitted,
                            "total_limit_raise_steam_signals": t.total_limit_raise_steam_signals,
                            "recent_steam": t.recent_steam,
                            "recent_deltas": deltas,
                        })
                        .to_string()
                    };
                    http_response("200 OK", "application/json", body.as_bytes())
                }
                "/api/deltas/spool" => {
                    let body = match sp.as_ref() {
                        Some(spool) => {
                            let (emitted, by_book) = {
                                let t = tr.lock().unwrap();
                                (t.total_deltas_emitted, t.deltas_by_book.clone())
                            };
                            let mut v = spool.status_json();
                            v["total_deltas_emitted"] = serde_json::json!(emitted);
                            v["deltas_by_book"] = serde_json::json!(by_book);
                            v.to_string()
                        }
                        None => serde_json::json!({ "enabled": false, "reason": "ABET_DELTA_SPOOL_DIR unset" }).to_string(),
                    };
                    http_response("200 OK", "application/json", body.as_bytes())
                }
                "/api/snapshot" => {
                    // Arc clones only: the offers themselves are not copied.
                    let (offers_clone, telem_vec) = {
                        let s = st.lock().unwrap();
                        (
                            s.offers_by_book.clone(),
                            s.telemetry_by_book.values().cloned().collect::<Vec<_>>(),
                        )
                    };
                    let rec = reconcile_books(&offers_clone);
                    let (tot_d, tot_st, rec_st, rec_d) = {
                        let t = tr.lock().unwrap();
                        (
                            t.total_deltas_emitted,
                            t.total_limit_raise_steam_signals,
                            t.recent_steam.iter().cloned().collect(),
                            t.recent_deltas.iter().cloned().collect(),
                        )
                    };
                    let snap = build_explorer_snapshot(
                        Utc::now().to_rfc3339(),
                        format!("rust-tokio-http2 ({}/{})", std::env::consts::OS, std::env::consts::ARCH),
                        "CLOUD_ZERO_BARRIER_DAEMON".to_string(),
                        rss_fn(),
                        0.0,
                        telem_vec,
                        &rec,
                        &offers_clone,
                        tot_d,
                        tot_st,
                        rec_st,
                        rec_d,
                    );
                    let body = serde_json::to_string(&snap).unwrap_or_else(|_| "{}".to_string());
                    http_response("200 OK", "application/json", body.as_bytes())
                }
                "/health" | "/metrics" => {
                    let body = {
                        let t = tr.lock().unwrap();
                        let s = st.lock().unwrap();
                        let empty = crate::explorer_server::BookRollingStats::default();
                        let mut books_json = BTreeMap::new();
                        let last_errs = last_errors();
                        let mut states: BTreeMap<&'static str, usize> = BTreeMap::new();
                        let kambi_blocked = kambi_gate().blocked_state();
                        let all_books: BTreeSet<&String> = s.expected_books.iter().chain(s.telemetry_by_book.keys()).collect();
                        for bk in all_books {
                            let tel = s.telemetry_by_book.get(bk);
                            let (offers, errors) = tel.map_or((0, 0), |t| (t.total_offers, t.errors_count));
                            let rs = s.book_stats.get(bk).unwrap_or(&empty);
                            let blocked = kambi_blocked.filter(|_| KAMBI_VERIFIED_SKINS.iter().any(|k| k.book_name == bk.as_str()));
                            let state = book_state(tel.is_some(), offers, errors, rs.empty_streak, blocked);
                            *states.entry(state).or_insert(0) += 1;
                            books_json.insert(
                                bk.clone(),
                                serde_json::json!({
                                    "state": state,
                                    "empty_streak": rs.empty_streak,
                                    "cycles": s.cycles_by_book.get(bk).copied().unwrap_or(0),
                                    "last_ms": tel.map_or(0.0, |t| t.cycle_ms),
                                    "offers": offers,
                                    "limits": tel.map_or(0, |t| t.offers_with_limit_usd),
                                    "errors": errors,
                                    "heartbeat_ms": t.last_heartbeat_ms_by_book.get(bk).copied().unwrap_or(0),
                                    "cycles_per_min": rs.cycles_per_min(),
                                    "deltas_per_min": rs.deltas_per_min(),
                                    "deltas_total": t.deltas_by_book.get(bk).copied().unwrap_or(0),
                                    "errors_total": rs.errors_total,
                                    "error_cycles": rs.error_cycles,
                                    "zero_offer_cycles": rs.zero_offer_cycles,
                                    "last_error": last_errs.get(bk).map(|(at, msg)| serde_json::json!({"at_ms": at, "msg": msg})),
                                }),
                            );
                        }
                        let mut lanes_json = BTreeMap::new();
                        for (lane, tel) in &s.lane_telemetry {
                            let mut v = s.lane_stats.get(lane).unwrap_or(&empty).to_json();
                            v["last_ms"] = serde_json::json!(tel.cycle_ms);
                            v["offers"] = serde_json::json!(tel.total_offers);
                            v["errors"] = serde_json::json!(tel.errors_count);
                            v["http_requests"] = serde_json::json!(tel.http_requests);
                            lanes_json.insert(lane.clone(), v);
                        }
                        let store_offers: usize = s.offers_by_book.values().map(|v| v.len()).sum();
                        let mut mem = alloc_tune::container_memory_json();
                        mem["rust_rss_mib"] = serde_json::json!(rss_fn());
                        mem["store_offers"] = serde_json::json!(store_offers);
                        mem["ledger_events"] = serde_json::json!(t.events_len());
                        serde_json::json!({
                            "status": "ok",
                            "service": "abet-scraper-fleet",
                            "uptime_sec": up_s,
                            "rss_mib": rss_fn(),
                            "memory": mem,
                            "cpu": alloc_tune::container_cpu_json(),
                            "kambi_gate": kambi_gate().status_json(),
                            "opens": {
                                "spooled": t.opens_spooled,
                                "already_archived_today": t.opens_already_archived,
                                "moves_while_down": t.moves_while_down,
                                "known_left": t.known_contracts.len(),
                            },
                            "books_active": s.telemetry_by_book.len(),
                            "books_expected": s.expected_books.len(),
                            "book_states": states,
                            "total_deltas_emitted": t.total_deltas_emitted,
                            "total_contracts_tracked": t.series_by_key.len(),
                            "total_ticks_stored": t.total_stored_ticks(),
                            "stale_out_of_order_skipped": t.stale_out_of_order_skipped,
                            "limit_raise_steam_signals": t.total_limit_raise_steam_signals,
                            "stream_lagged_frames": STREAM_LAGGED_FRAMES.load(Ordering::Relaxed),
                            "delta_spool": sp.as_ref().map(|x| x.status_json()).unwrap_or_else(|| serde_json::json!({"enabled": false})),
                            "lanes": lanes_json,
                            "books": books_json,
                        })
                        .to_string()
                    };
                    http_response("200 OK", "application/json", body.as_bytes())
                }
                _ => http_response("404 Not Found", "application/json", br#"{"error":"not_found"}"#),
            };

            let _ = sock.write_all(&resp).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_momentary_zero_is_not_reported_as_a_failure() {
        let mut rs = BookRollingStats::default();
        let mut seen = Vec::new();
        for offers in [10usize, 0, 0, 0, 0, 7] {
            rs.record(0, 0, u64::from(offers == 0), offers);
            seen.push(book_state(true, offers, usize::from(offers == 0), rs.empty_streak, None));
        }
        assert_eq!(seen, vec!["ok", "empty_now", "empty_now", "failing", "failing", "ok"]);
        assert_eq!(book_state(true, 0, 0, 9, None), "no_markets");
        assert_eq!(book_state(false, 0, 0, 0, None), "waiting");
        assert_eq!(book_state(false, 0, 0, 0, Some("refused")), "refused");
        assert_eq!(book_state(true, 0, 5, 9, Some("paused")), "paused");
        // Offers from the last good fetch are still current: the pause does not hide them.
        assert_eq!(book_state(true, 900, 5, 0, Some("refused")), "ok");
    }
}
