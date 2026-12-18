//! Lightweight Async HTTP Server for Cloud Daemon Mode (`0.0.0.0:$ABET_PROOF_PORT`, default `7860`).
//!
//! Routes:
//!   - `GET /`                    -> Interactive Bloomberg Market & Liquidity Explorer UI
//!   - `GET /api/snapshot`        -> Live reconciled JSON snapshot
//!   - `GET /api/steam`           -> Live sharp limit-raise steam & recent price deltas JSON
//!   - `GET /api/series?...`      -> Unlimited server-side per-contract delta history + live heartbeat
//!   - `GET /api/telemetry/stream`-> Zero-latency NDJSON live broadcast stream (delta ticks + book heartbeats)
//!   - `GET /health`              -> Lightweight HF Space health check JSON

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::Utc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

use crate::delta::{DeltaTracker, SeriesQuery};
use crate::engines::BookTelemetry;
use crate::explorer_ui::{build_explorer_snapshot, render_explorer_html};
use crate::matrix::reconcile_books;
use crate::rosetta::CanonicalOffer;

#[derive(Default)]
pub struct LiveFleetStore {
    pub offers_by_book: BTreeMap<String, Vec<CanonicalOffer>>,
    pub telemetry_by_book: BTreeMap<String, BookTelemetry>,
    pub cycles_by_book: BTreeMap<String, u64>,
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
        let tr = tracker.clone();
        let st = store.clone();
        let html = index_html.clone();
        let tx = telemetry_tx.clone();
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
                loop {
                    match tokio::time::timeout(std::time::Duration::from_secs(20), rx.recv()).await {
                        Ok(Ok(line)) => {
                            if sock.write_all(line.as_bytes()).await.is_err()
                                || sock.write_all(b"\n").await.is_err()
                            {
                                break;
                            }
                        }
                        Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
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
                        let heartbeat_ms = q_book
                            .as_deref()
                            .and_then(|b| t.last_heartbeat_ms_by_book.get(b).copied())
                            .or_else(|| matched.iter().map(|m| m.last_seen_ms).max())
                            .unwrap_or(0);
                        let cycles = q_book
                            .as_deref()
                            .and_then(|b| s.cycles_by_book.get(b).copied())
                            .unwrap_or(0);
                        let book_offers = q_book
                            .as_deref()
                            .and_then(|b| s.telemetry_by_book.get(b).map(|tel| tel.total_offers))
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
                "/api/snapshot" => {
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
                        let mut books_json = BTreeMap::new();
                        for (bk, tel) in &s.telemetry_by_book {
                            books_json.insert(
                                bk.clone(),
                                serde_json::json!({
                                    "cycles": s.cycles_by_book.get(bk).copied().unwrap_or(0),
                                    "last_ms": tel.cycle_ms,
                                    "offers": tel.total_offers,
                                    "limits": tel.offers_with_limit_usd,
                                    "errors": tel.errors_count,
                                    "heartbeat_ms": t.last_heartbeat_ms_by_book.get(bk).copied().unwrap_or(0),
                                }),
                            );
                        }
                        serde_json::json!({
                            "status": "ok",
                            "service": "abet-scraper-fleet",
                            "uptime_sec": up_s,
                            "rss_mib": rss_fn(),
                            "books_active": s.telemetry_by_book.len(),
                            "total_deltas_emitted": t.total_deltas_emitted,
                            "total_contracts_tracked": t.series_by_key.len(),
                            "total_ticks_stored": t.total_stored_ticks(),
                            "limit_raise_steam_signals": t.total_limit_raise_steam_signals,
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
