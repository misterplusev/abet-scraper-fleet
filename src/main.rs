mod delta;
mod engines;
mod matrix;
mod rosetta;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Serialize;
use sysinfo::{Pid, ProcessesToUpdate, System};

use crate::delta::{push_deltas_to_hub, DeltaTracker};
use crate::engines::{
    betonline::scrape_betonline,
    betopenly::scrape_betopenly,
    bovada::scrape_bovada,
    build_http2_client,
    fanduel::scrape_fanduel,
    kalshi::scrape_kalshi,
    kambi::{scrape_kambi_skin, KAMBI_VERIFIED_SKINS},
    matchbook::scrape_matchbook,
    polymarket::scrape_polymarket,
    prophetx::scrape_prophetx,
    smarkets::scrape_smarkets,
    underdog::scrape_underdog,
    BookCycleResult, BookTelemetry,
};
use crate::matrix::{reconcile_books, ReconcileReport};
use crate::rosetta::CanonicalOffer;

fn current_rss_mib() -> f64 {
    let mut sys = System::new();
    let pid = Pid::from_u32(std::process::id());
    sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
    sys.process(pid)
        .map(|p| ((p.memory() as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0)
        .unwrap_or(0.0)
}

#[derive(Serialize)]
struct OnceProofSummary {
    generated_at: String,
    runtime: String,
    peak_rss_mib: f64,
    total_wall_ms: f64,
    books_count: usize,
    total_offers_all_books: usize,
    shared_events_count: usize,
    married_offers_count: usize,
    market_families_discovered: usize,
    accounting_100pct_verified: bool,
    telemetry: Vec<BookTelemetry>,
    book_totals: BTreeMap<String, crate::matrix::BucketCounts>,
    married_samples: Vec<crate::matrix::MarriedRow>,
    near_miss_samples: Vec<crate::matrix::NearMissSample>,
}

fn render_proof_html(summary: &OnceProofSummary, rec: &ReconcileReport) -> String {
    let mut book_rows = String::new();
    for t in &summary.telemetry {
        let up_txt = t
            .upstream_total_events
            .map(|u| format!("{}/{} ({:.1}%)", t.captured_events, u, t.completeness_pct))
            .unwrap_or_else(|| format!("{}", t.captured_events));
        book_rows.push_str(&format!(
            "<tr><td><b>{}</b></td><td>{}</td><td class='num ok'>{:.1} ms</td><td class='num'>{}</td><td class='num'>{:.1} KB</td><td class='num'>{}</td><td class='num'>{}</td><td class='num'>{}</td><td class='num ok'>{}</td><td class='num'>{}</td><td class='num'>{}</td></tr>",
            t.book.to_uppercase(),
            t.engine,
            t.cycle_ms,
            t.http_requests,
            t.raw_kb,
            t.sports_active,
            t.leagues_count,
            up_txt,
            t.total_offers,
            t.offers_with_limit_usd,
            t.errors_count
        ));
    }

    let top_fams: Vec<&String> = rec.market_families.iter().take(40).collect();
    let fam_heads: String = top_fams.iter().map(|f| format!("<th>{f}</th>")).collect();
    let mut mat_rows = String::new();
    for b in &rec.books {
        let bt = &rec.book_totals[b];
        let cells: String = top_fams
            .iter()
            .map(|f| {
                if let Some(c) = rec.matrix.get(b).and_then(|m| m.get(*f)) {
                    if c.total > 0 {
                        return format!("<td class='num'>{} ({}✓)</td>", c.total, c.married_exact + c.married_equiv);
                    }
                }
                "<td class='num dim'>—</td>".to_string()
            })
            .collect();
        mat_rows.push_str(&format!(
            "<tr><td><b>{}</b></td><td class='num'><b>{}</b></td><td class='num ok'>{}</td><td class='num ok'>{}</td><td class='num warn'>{}</td><td class='num bad'>{}</td><td class='num'>{}</td>{}</tr>",
            b.to_uppercase(),
            bt.total,
            bt.married_exact,
            bt.married_equiv,
            bt.rule_diff,
            bt.near_miss,
            bt.unique,
            cells
        ));
    }

    let mut mar_rows = String::new();
    for m in rec.married_rows.iter().take(250) {
        let quotes_str: String = m
            .quotes
            .iter()
            .map(|(bk, q)| {
                let lim = q.limit_usd.map(|l| format!(" ${l:.0}")).unwrap_or_default();
                let am = q.american.map(|a| format!("{a:+}")).unwrap_or_else(|| "—".to_string());
                format!("<span class='pill'><b>{bk}</b> {:.3} ({am}){lim}</span>", q.decimal)
            })
            .collect();
        mar_rows.push_str(&format!(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td class='num ok'>{}</td><td>{}</td></tr>",
            m.sport, m.league, m.event_name, m.market_family, m.subject, m.predicate, m.books_count, quotes_str
        ));
    }

    format!(
        r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><title>αβet Rust Cloud Scraper Fleet Proof</title>
<style>
body{{background:#070b14;color:#e2e8f0;font-family:ui-monospace,Consolas,monospace;margin:0;padding:18px;font-size:12px}}
h1{{margin:0 0 4px;font-size:18px;color:#f8fafc}} .alpha{{color:#f5b942}} .sub{{color:#94a3b8;margin-bottom:14px}}
.card{{background:#0f172a;border:1px solid #1e293b;border-radius:10px;padding:14px;margin-bottom:14px}}
.card h2{{margin:0 0 8px;font-size:13px;color:#f5b942;text-transform:uppercase}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin-bottom:14px}}
.kbox{{background:#0f172a;border:1px solid #1e293b;border-radius:8px;padding:10px}}
.kbox .lbl{{font-size:10px;color:#94a3b8;text-transform:uppercase}} .kbox .val{{font-size:16px;font-weight:800;margin-top:3px}}
.scroll{{max-height:420px;overflow:auto;border:1px solid #1e293b;border-radius:8px}}
table{{width:100%;border-collapse:collapse;font-size:11px}}
th,td{{padding:5px 7px;border-bottom:1px solid #1e293b;text-align:left;white-space:nowrap}}
th{{background:#0b1120;color:#94a3b8;position:sticky;top:0}}
.num{{text-align:right}} .ok{{color:#4ade80;font-weight:700}} .warn{{color:#f59e0b;font-weight:700}} .bad{{color:#f87171;font-weight:700}} .dim{{color:#475569}}
.pill{{display:inline-block;padding:2px 6px;border-radius:999px;background:#1e293b;border:1px solid #334155;margin:1px 3px 1px 0;font-size:10px}}
</style></head><body>
<h1><span class="alpha">α</span>βet PURE RUST CLOUD SCRAPER FLEET — EXHAUSTIVE MULTI-BOOK PROOF</h1>
<div class="sub">Generated UTC: {} · Runtime: {} · 100% Accounting Verified: <b class="ok">{}</b></div>
<div class="kpis">
  <div class="kbox"><div class="lbl">All {} Books Wall Time</div><div class="val ok">{:.1} ms</div></div>
  <div class="kbox"><div class="lbl">Peak Process RSS</div><div class="val ok">{:.2} MiB</div></div>
  <div class="kbox"><div class="lbl">Total Live Offers</div><div class="val ok">{}</div></div>
  <div class="kbox"><div class="lbl">Shared Events (≥2 Books)</div><div class="val ok">{}</div></div>
  <div class="kbox"><div class="lbl">Married Offers</div><div class="val ok">{}</div></div>
  <div class="kbox"><div class="lbl">Canon Market Families</div><div class="val ok">{}</div></div>
</div>
<div class="card"><h2>1. Per-Book Concurrent Rust Engine Telemetry (11 Shared Engines → {} Live Books!)</h2>
<div class="scroll"><table><thead><tr><th>Book</th><th>Shared Engine</th><th class="num">Cycle ms</th><th class="num">HTTP</th><th class="num">Raw KB</th><th class="num">Sports</th><th class="num">Leagues</th><th class="num">Events</th><th class="num">Offers</th><th class="num">$ Limits</th><th class="num">Err</th></tr></thead><tbody>{}</tbody></table></div></div>
<div class="card"><h2>2. Growing 2D Matrix (Books Vertical × Canonical Market Families Horizontal)</h2>
<div class="scroll"><table><thead><tr><th>Book</th><th class="num">Total</th><th class="num">Married</th><th class="num">Equiv</th><th class="num">RuleDiff</th><th class="num">NearMiss</th><th class="num">Unique</th>{}</tr></thead><tbody>{}</tbody></table></div></div>
<div class="card"><h2>3. Live Married Offers Across All {} Books (Sorted by Book Depth)</h2>
<div class="scroll"><table><thead><tr><th>Sport</th><th>League</th><th>Event</th><th>Market</th><th>Subject</th><th>Predicate</th><th class="num">Books</th><th>Quotes (+ $ Limits)</th></tr></thead><tbody>{}</tbody></table></div></div>
</body></html>"#,
        summary.generated_at,
        summary.runtime,
        summary.accounting_100pct_verified,
        summary.books_count,
        summary.total_wall_ms,
        summary.peak_rss_mib,
        summary.total_offers_all_books,
        summary.shared_events_count,
        summary.married_offers_count,
        summary.market_families_discovered,
        summary.books_count,
        book_rows,
        fam_heads,
        mat_rows,
        summary.books_count,
        mar_rows
    )
}

async fn run_all_books_once(client: &reqwest::Client, fd_deep_events: usize) -> Vec<BookCycleResult> {
    let mut handles = Vec::with_capacity(10 + KAMBI_VERIFIED_SKINS.len());
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_fanduel(&c, fd_deep_events).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_matchbook(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_kalshi(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_polymarket(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_betonline(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_prophetx(&c, 40).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_betopenly(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_bovada(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_smarkets(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_underdog(&c).await }));
    }
    for skin in KAMBI_VERIFIED_SKINS {
        let c = client.clone();
        let sk = skin.clone();
        handles.push(tokio::spawn(async move { scrape_kambi_skin(&c, &sk).await }));
    }
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(res) = h.await {
            out.push(res);
        }
    }
    out
}

async fn cmd_once(out_dir: PathBuf) {
    let client = build_http2_client();
    let t0 = Instant::now();
    let results = run_all_books_once(&client, 10).await;
    let total_wall_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    let mut telemetry = Vec::new();
    let mut offers_by_book: BTreeMap<String, Vec<CanonicalOffer>> = BTreeMap::new();
    let mut total_offers = 0usize;

    for r in results {
        total_offers += r.offers.len();
        offers_by_book.insert(r.telemetry.book.clone(), r.offers);
        telemetry.push(r.telemetry);
    }

    let rec = reconcile_books(&offers_by_book);
    let rss = current_rss_mib();

    let summary = OnceProofSummary {
        generated_at: Utc::now().to_rfc3339(),
        runtime: format!("rust-tokio-http2 ({}/{})", std::env::consts::OS, std::env::consts::ARCH),
        peak_rss_mib: rss,
        total_wall_ms,
        books_count: telemetry.len(),
        total_offers_all_books: total_offers,
        shared_events_count: rec.shared_events_count,
        married_offers_count: rec.married_offers_count,
        market_families_discovered: rec.market_families_count,
        accounting_100pct_verified: rec.accounting_100pct_verified,
        telemetry,
        book_totals: rec.book_totals.clone(),
        married_samples: rec.married_rows.iter().take(12).cloned().collect(),
        near_miss_samples: rec.near_miss_samples.iter().take(10).cloned().collect(),
    };

    let _ = std::fs::create_dir_all(&out_dir);
    let html = render_proof_html(&summary, &rec);
    let html_path = out_dir.join("RUST_FLEET_PROOF.html");
    let json_path = out_dir.join("rust_proof_summary.json");
    let _ = std::fs::write(&html_path, html);
    let _ = std::fs::write(&json_path, serde_json::to_string_pretty(&summary).unwrap_or_default());

    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "runtime": summary.runtime,
            "peak_rss_mib": summary.peak_rss_mib,
            "total_wall_ms_all_books": summary.total_wall_ms,
            "books_count": summary.books_count,
            "total_offers_all_books": summary.total_offers_all_books,
            "shared_events_count": summary.shared_events_count,
            "married_offers_count": summary.married_offers_count,
            "market_families_discovered": summary.market_families_discovered,
            "accounting_100pct_verified": summary.accounting_100pct_verified,
            "proof_html": html_path,
            "telemetry": summary.telemetry,
            "book_totals": summary.book_totals,
        }))
        .unwrap()
    );
}

#[derive(Serialize)]
struct SoakBookStats {
    cycles_completed: usize,
    cycles_per_min: f64,
    avg_cycle_ms: f64,
    avg_offers: usize,
}

async fn cmd_soak(secs: u64, out_dir: PathBuf) {
    let client = build_http2_client();
    let deadline = Instant::now() + Duration::from_secs(secs);
    let t0 = Instant::now();
    let tracker = Arc::new(Mutex::new(DeltaTracker::default()));
    let stats: Arc<Mutex<BTreeMap<String, Vec<(f64, usize)>>>> = Arc::new(Mutex::new(BTreeMap::new()));

    let mut handles = Vec::new();

    // Zero-sleep back-to-back FanDuel loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_fanduel(&c, 0).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Matchbook loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_matchbook(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Kalshi loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_kalshi(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Polymarket loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_polymarket(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back BetOnline loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_betonline(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back ProphetX loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_prophetx(&c, 25).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back BetOpenly loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_betopenly(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Bovada loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_bovada(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Smarkets loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_smarkets(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Underdog DFS (isolated) loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_underdog(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Kambi shared-engine loops (18 verified books!)
    for skin in KAMBI_VERIFIED_SKINS {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        let sk = skin.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_kambi_skin(&c, &sk).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let elapsed = t0.elapsed().as_secs_f64();
    let rss = current_rss_mib();
    let tr = tracker.lock().unwrap();
    let st = stats.lock().unwrap();

    let mut per_book: BTreeMap<String, SoakBookStats> = BTreeMap::new();
    for (b, rows) in st.iter() {
        let n = rows.len().max(1);
        let avg_ms = rows.iter().map(|x| x.0).sum::<f64>() / n as f64;
        let avg_off = rows.iter().map(|x| x.1).sum::<usize>() / n;
        per_book.insert(
            b.clone(),
            SoakBookStats {
                cycles_completed: rows.len(),
                cycles_per_min: ((rows.len() as f64 / elapsed) * 60.0 * 10.0).round() / 10.0,
                avg_cycle_ms: (avg_ms * 10.0).round() / 10.0,
                avg_offers: avg_off,
            },
        );
    }

    let book_cnt = per_book.len().max(1) as f64;
    let delta_mb_day = (tr.total_compressed_delta_bytes as f64 / elapsed) * 86400.0 / (1024.0 * 1024.0);
    let est_gb_mo_50books = delta_mb_day * (50.0 / book_cnt) * 30.0 / 1024.0;

    let report = serde_json::json!({
        "mode": format!("RUST_ZERO_SLEEP_BACK_TO_BACK_{}_BOOKS_SOAK", per_book.len()),
        "elapsed_sec": (elapsed * 100.0).round() / 100.0,
        "books_active": per_book.len(),
        "peak_rss_mib_all_books": rss,
        "rss_mib_per_book": ((rss / book_cnt) * 100.0).round() / 100.0,
        "total_deltas_emitted": tr.total_deltas_emitted,
        "price_deltas": tr.total_price_deltas,
        "major_limit_deltas": tr.total_major_limit_deltas,
        "deltas_per_sec": ((tr.total_deltas_emitted as f64 / elapsed) * 100.0).round() / 100.0,
        "limit_raise_steam_signals": tr.total_limit_raise_steam_signals,
        "compressed_delta_bytes": tr.total_compressed_delta_bytes,
        "est_delta_mb_per_day_active_books": (delta_mb_day * 100.0).round() / 100.0,
        "est_delta_gb_per_month_50books": (est_gb_mo_50books * 100.0).round() / 100.0,
        "books": per_book,
    });

    let _ = std::fs::create_dir_all(&out_dir);
    let _ = std::fs::write(out_dir.join("rust_soak_all_books.json"), serde_json::to_string_pretty(&report).unwrap());
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let out_dir = std::env::var("ABET_PROOF_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(r"D:\abet_cache\rust_fleet_proof"));

    if args.iter().any(|a| a == "--soak") {
        let idx = args.iter().position(|a| a == "--soak").unwrap();
        let secs: u64 = args.get(idx + 1).and_then(|s| s.parse().ok()).unwrap_or(15);
        cmd_soak(secs, out_dir).await;
    } else if args.iter().any(|a| a == "--daemon") {
        run_cloud_actor_daemon().await;
    } else {
        cmd_once(out_dir).await;
    }
}

/// True Zero-Barrier Independent Per-Book Actor Fleet + Built-in Cloud `/health` Endpoint (Port 7860).
/// Every book runs its OWN zero-sleep async loop and immediately pushes deltas over an `mpsc` channel
/// so fast books (BetOnline 240ms, BetOpenly 300ms, Kalshi 500ms, FanDuel 800ms) NEVER wait on slower books!
async fn run_cloud_actor_daemon() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    let hub_url = std::env::var("HUB_PUSH_URL").ok().filter(|s| !s.trim().is_empty());
    let hub_tok = std::env::var("HUB_PUSH_TOKEN").ok();
    let port: u16 = std::env::var("ABET_PROOF_PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(7860);

    let total_books = 10 + KAMBI_VERIFIED_SKINS.len();
    println!(
        "[abet-scraper-fleet] Starting TRUE ZERO-BARRIER cloud actor daemon ({total_books} books, 11 shared engines, port={port}, hub_push={})...",
        hub_url.is_some()
    );

    let client = build_http2_client();
    let tracker = Arc::new(Mutex::new(DeltaTracker::default()));
    let book_metrics: Arc<Mutex<BTreeMap<String, serde_json::Value>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let (tx, mut rx) = mpsc::channel::<Vec<crate::delta::PriceDelta>>(256);
    let started_at = Instant::now();

    // Non-blocking Hub Delta Pusher actor (consumes mpsc immediately as each book finishes!)
    {
        let c = client.clone();
        let hub_url_c = hub_url.clone();
        let hub_tok_c = hub_tok.clone();
        tokio::spawn(async move {
            while let Some(batch) = rx.recv().await {
                if let Some(ref url) = hub_url_c {
                    let _ = push_deltas_to_hub(&c, url, hub_tok_c.as_deref(), &batch).await;
                }
            }
        });
    }

    // Spawn 15 completely independent zero-sleep book actors (ZERO barrier sync!)
    macro_rules! spawn_actor {
        ($c_ident:ident, $call:expr) => {{
            let $c_ident = client.clone();
            let tr = tracker.clone();
            let bm = book_metrics.clone();
            let tx_c = tx.clone();
            tokio::spawn(async move {
                let mut cycles = 0u64;
                loop {
                    let res = $call.await;
                    cycles += 1;
                    let deltas = tr.lock().unwrap().ingest(&res.offers);
                    bm.lock().unwrap().insert(
                        res.telemetry.book.clone(),
                        serde_json::json!({
                            "cycles": cycles,
                            "last_ms": res.telemetry.cycle_ms,
                            "offers": res.telemetry.total_offers,
                            "errors": res.telemetry.errors_count,
                        }),
                    );
                    if !deltas.is_empty() {
                        let _ = tx_c.try_send(deltas);
                    }
                }
            });
        }};
    }

    spawn_actor!(c, scrape_fanduel(&c, 0));
    spawn_actor!(c, scrape_matchbook(&c));
    spawn_actor!(c, scrape_kalshi(&c));
    spawn_actor!(c, scrape_polymarket(&c));
    spawn_actor!(c, scrape_betonline(&c));
    spawn_actor!(c, scrape_prophetx(&c, 35));
    spawn_actor!(c, scrape_betopenly(&c));
    spawn_actor!(c, scrape_bovada(&c));
    spawn_actor!(c, scrape_smarkets(&c));
    spawn_actor!(c, scrape_underdog(&c));
    for skin in KAMBI_VERIFIED_SKINS {
        let sk = skin.clone();
        let c = client.clone();
        let tr = tracker.clone();
        let bm = book_metrics.clone();
        let tx_c = tx.clone();
        tokio::spawn(async move {
            let mut cycles = 0u64;
            loop {
                let res = scrape_kambi_skin(&c, &sk).await;
                cycles += 1;
                let deltas = tr.lock().unwrap().ingest(&res.offers);
                bm.lock().unwrap().insert(
                    res.telemetry.book.clone(),
                    serde_json::json!({
                        "cycles": cycles,
                        "last_ms": res.telemetry.cycle_ms,
                        "offers": res.telemetry.total_offers,
                        "errors": res.telemetry.errors_count,
                    }),
                );
                if !deltas.is_empty() {
                    let _ = tx_c.try_send(deltas);
                }
            }
        });
    }

    // Built-in minimal HTTP `/health` & `/metrics` server for HuggingFace Space #2 health checks
    if let Ok(listener) = TcpListener::bind(("0.0.0.0", port)).await {
        loop {
            if let Ok((mut sock, _)) = listener.accept().await {
                let tr = tracker.clone();
                let bm = book_metrics.clone();
                let up_s = started_at.elapsed().as_secs();
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let body = {
                        let t = tr.lock().unwrap();
                        let m = bm.lock().unwrap();
                        serde_json::json!({
                            "status": "ok",
                            "service": "abet-scraper-fleet",
                            "uptime_sec": up_s,
                            "rss_mib": current_rss_mib(),
                            "books_active": m.len(),
                            "total_deltas_emitted": t.total_deltas_emitted,
                            "limit_raise_steam_signals": t.total_limit_raise_steam_signals,
                            "books": *m,
                        })
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        }
    }
}
