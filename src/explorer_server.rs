//! Lightweight Async HTTP Server for Cloud Daemon Mode (`0.0.0.0:$ABET_PROOF_PORT`, default `7860`).
//!
//! Routes:
//!   - `GET /`             -> Interactive Bloomberg Market & Liquidity Explorer UI (polls `/api/snapshot` every 3s)
//!   - `GET /api/snapshot` -> Live reconciled JSON snapshot (KPIs, 28 books, married/liquidity/props/DFS, steam)
//!   - `GET /api/steam`    -> Live sharp limit-raise steam & recent price deltas JSON
//!   - `GET /health`       -> Lightweight HF Space #2 health check JSON

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::Utc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::delta::DeltaTracker;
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

pub async fn serve_explorer_http(
    port: u16,
    started_at: Instant,
    rss_fn: fn() -> f64,
    tracker: Arc<Mutex<DeltaTracker>>,
    store: Arc<Mutex<LiveFleetStore>>,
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
        let up_s = started_at.elapsed().as_secs();

        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req_line = std::str::from_utf8(&buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("GET / HTTP/1.1");
            let path = req_line.split_whitespace().nth(1).unwrap_or("/");
            let clean_path = path.split('?').next().unwrap_or("/");

            let resp = match clean_path {
                "/" | "/index.html" => http_response("200 OK", "text/html; charset=utf-8", &html),
                "/api/steam" => {
                    let body = {
                        let t = tr.lock().unwrap();
                        serde_json::json!({
                            "total_deltas_emitted": t.total_deltas_emitted,
                            "total_limit_raise_steam_signals": t.total_limit_raise_steam_signals,
                            "recent_steam": t.recent_steam,
                            "recent_deltas": t.recent_deltas,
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
