mod alloc_tune;
mod delta;
mod delta_spool;
mod engines;
mod explorer_server;
mod explorer_ui;
mod hub_push;
mod matrix;
mod rosetta;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Serialize;
use sysinfo::{Pid, ProcessesToUpdate, System};

use crate::delta::{delta_to_stream_frame, open_frame_json, parse_known_contracts, BookHeartbeat, DeltaTracker, PriceDelta};
use crate::delta_spool::{DeltaSpool, SpoolLine};
use crate::explorer_server::{serve_explorer_http, LiveFleetStore};
use crate::explorer_ui::{build_explorer_snapshot, render_explorer_html};
use crate::hub_push::{canonical_hub_bookmaker, send_hub_batch_with_ack, HubPushConfig, HubVenuePublisher};
use crate::engines::{
    altenar::{scrape_altenar_brand, ALTENAR_VERIFIED_BRANDS},
    betconstruct::{scrape_betconstruct_site, BETCONSTRUCT_VERIFIED_SITES},
    betmgm::{scrape_betmgm_board, scrape_betmgm_deep},
    betonline::scrape_betonline,
    betopenly::scrape_betopenly,
    betr_au::scrape_betr_au,
    betway::scrape_betway,
    bookmaker::scrape_bookmaker,
    bovada::scrape_bovada,
    build_http2_client,
    draftkings::{scrape_draftkings_board, scrape_draftkings_deep},
    espnbet::scrape_espnbet,
    fanduel::scrape_fanduel,
    fliff::scrape_fliff,
    gemini::scrape_gemini,
    hardrock::scrape_hardrock,
    kalshi::scrape_kalshi,
    kambi::{kambi_lane, scrape_kambi_skin, KambiPlan, KambiSkinState, KAMBI_VERIFIED_SKINS},
    kambi_gate::{kambi_gate, Lane},
    lowvig::scrape_lowvig,
    manifold::scrape_manifold,
    matchbook::scrape_matchbook,
    novig::scrape_novig,
    openbet_cms::{scrape_entain_cms, ENTAIN_CMS_BRANDS},
    openbet_gateway::{scrape_openbet_gateway, OPENBET_GATEWAY_BRANDS},
    polymarket::scrape_polymarket,
    predictit::scrape_predictit,
    prizepicks::scrape_prizepicks,
    prophetx::scrape_prophetx,
    smarkets::scrape_smarkets,
    underdog::scrape_underdog,
    BookCycleResult, BookTelemetry,
};
use crate::matrix::reconcile_books;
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

async fn run_all_books_once(client: &reqwest::Client, fd_deep_events: usize) -> Vec<BookCycleResult> {
    let mut handles = Vec::with_capacity(
        20 + KAMBI_VERIFIED_SKINS.len()
            + ALTENAR_VERIFIED_BRANDS.len()
            + BETCONSTRUCT_VERIFIED_SITES.len()
            + OPENBET_GATEWAY_BRANDS.len()
            + ENTAIN_CMS_BRANDS.len(),
    );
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
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_prizepicks(&c, 450).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_novig(&c, 12).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_fliff(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_betr_au(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_gemini(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_manifold(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_predictit(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_lowvig(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_bookmaker(&c).await }));
    }
    {
        let c = client.clone();
        handles.push(tokio::spawn(async move { scrape_betway(&c).await }));
    }
    let kambi_sem = Arc::new(tokio::sync::Semaphore::new(6));
    let altenar_sem = Arc::new(tokio::sync::Semaphore::new(6));
    let bc_sem = Arc::new(tokio::sync::Semaphore::new(3));
    for skin in KAMBI_VERIFIED_SKINS {
        let c = client.clone();
        let sk = skin.clone();
        let sem = kambi_sem.clone();
        // Pull deep player props, team props, alt lines & futures on flagship US Kambi skins (`ballybet`, `betrivers_pa`)
        // in --once proof (and across key skins in --daemon mode!) without flooding Kambi CDN burst limits.
        let deep_n = if matches!(sk.book_name, "ballybet" | "betrivers_pa") { 8 } else { 0 };
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.ok();
            scrape_kambi_skin(&c, &sk, deep_n, &KambiPlan::FULL, &mut KambiSkinState::default()).await
        }));
    }
    for brand in ALTENAR_VERIFIED_BRANDS {
        let c = client.clone();
        let b = brand.clone();
        let sem = altenar_sem.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.ok();
            scrape_altenar_brand(&c, &b).await
        }));
    }
    for site in BETCONSTRUCT_VERIFIED_SITES {
        let c = client.clone();
        let s = site.clone();
        let sem = bc_sem.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire_owned().await.ok();
            scrape_betconstruct_site(&c, &s).await
        }));
    }
    for brand in OPENBET_GATEWAY_BRANDS {
        let c = client.clone();
        let b = brand.clone();
        handles.push(tokio::spawn(async move { scrape_openbet_gateway(&c, &b).await }));
    }
    for brand in ENTAIN_CMS_BRANDS {
        let c = client.clone();
        let b = brand.clone();
        handles.push(tokio::spawn(async move { scrape_entain_cms(&c, &b).await }));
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

    let explorer_snap = build_explorer_snapshot(
        summary.generated_at.clone(),
        summary.runtime.clone(),
        format!("ONCE_PROOF_{}_BOOKS", summary.books_count),
        summary.peak_rss_mib,
        summary.total_wall_ms,
        summary.telemetry.clone(),
        &rec,
        &offers_by_book,
        0,
        0,
        Vec::new(),
        Vec::new(),
    );

    let _ = std::fs::create_dir_all(&out_dir);
    let html = render_explorer_html(Some(&explorer_snap), false);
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
            let mut state = KambiSkinState::default();
            while Instant::now() < deadline {
                let res = scrape_kambi_skin(&c, &sk, 0, &KambiPlan::FULL, &mut state).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Altenar shared-engine loops (3 verified brands!)
    for brand in ALTENAR_VERIFIED_BRANDS {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        let b = brand.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_altenar_brand(&c, &b).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back OpenBet Gateway v3 loops (2 verified brands!)
    for brand in OPENBET_GATEWAY_BRANDS {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        let b = brand.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_openbet_gateway(&c, &b).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Entain CMS loops (2 verified brands!)
    for brand in ENTAIN_CMS_BRANDS {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        let b = brand.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_entain_cms(&c, &b).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Novig v3 Catalog CLOB loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_novig(&c, 6).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Fliff loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_fliff(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Zero-sleep back-to-back Betr AU loop
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let res = scrape_betr_au(&c).await;
                tr.lock().unwrap().ingest(&res.offers);
                st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
            }
        }));
    }

    // Polite single-pass PrizePicks soak actor (honors 20s cache TTL & RateLimit: 0!)
    {
        let c = client.clone();
        let tr = tracker.clone();
        let st = stats.clone();
        handles.push(tokio::spawn(async move {
            let res = scrape_prizepicks(&c, 500).await;
            tr.lock().unwrap().ingest(&res.offers);
            st.lock().unwrap().entry(res.telemetry.book).or_default().push((res.telemetry.cycle_ms, res.offers.len()));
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
    let hub_cfg = HubPushConfig::from_env().map(Arc::new);
    let port: u16 = std::env::var("ABET_PROOF_PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(7860);
    let book_filter: Option<std::collections::HashSet<String>> = std::env::var("FLEET_BOOK_FILTER")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .filter(|s: &std::collections::HashSet<String>| !s.is_empty());
    let enabled_book = |slug: &str| -> bool {
        match &book_filter {
            Some(set) => set.contains(&slug.to_ascii_lowercase()),
            None => true,
        }
    };

    let total_books = 24
        + KAMBI_VERIFIED_SKINS.len()
        + ALTENAR_VERIFIED_BRANDS.len()
        + BETCONSTRUCT_VERIFIED_SITES.len()
        + OPENBET_GATEWAY_BRANDS.len()
        + ENTAIN_CMS_BRANDS.len();
    println!(
        "[abet-scraper-fleet] Starting TRUE ZERO-BARRIER cloud actor daemon + Bloomberg Explorer ({total_books} books, 29 per-book/shared engines, port={port}, hub_push={}, filter={:?})...",
        hub_cfg.is_some(),
        book_filter.as_ref().map(|s| s.len())
    );

    let client = build_http2_client();
    let arena_max = alloc_tune::configure_from_env();
    let tracker = Arc::new(Mutex::new(DeltaTracker::default()));
    let store = Arc::new(Mutex::new(LiveFleetStore::default()));
    // Live view bus only (WebSocket tape); the archive is fed by the lossless spool below.
    let (telemetry_tx, _) = tokio::sync::broadcast::channel::<String>(16384);
    let spool = DeltaSpool::from_env();
    if let Some(sp) = spool.as_ref() {
        // Contracts already archived today (written by Space #3's archiver just before this process starts).
        if let Ok(bytes) = std::fs::read(sp.dir.join("known_contracts.bin")) {
            let known = parse_known_contracts(&bytes);
            println!("[abet-scraper-fleet] {} contracts already archived today", known.len());
            tracker.lock().unwrap().known_contracts = known;
        }
    }
    println!(
        "[abet-scraper-fleet] malloc_arena_max={arena_max} delta_spool={}",
        spool.as_ref().map(|s| s.dir.display().to_string()).unwrap_or_else(|| "off".to_string())
    );
    let trim_secs = alloc_tune::trim_interval_secs();
    if trim_secs > 0 {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(trim_secs)).await;
                let _ = tokio::task::spawn_blocking(alloc_tune::trim).await;
            }
        });
    }
    let started_at = Instant::now();
    let fanduel_deep_events: usize = std::env::var("FANDUEL_DEEP_EVENTS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(14);
    let draftkings_deep_events: usize = std::env::var("DRAFTKINGS_DEEP_EVENTS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(3);
    let betmgm_deep_enabled: bool = std::env::var("BETMGM_DEEP_COMPS")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(true);

    // Non-blocking per-book Hub publisher: Space #1 WAL-ACK pushes never stall a scraper actor.
    // The slot carries the SAME `Arc` the store holds, so no extra copy of the offers exists.
    let spawn_hub_pusher = |client: reqwest::Client, cfg: Arc<HubPushConfig>| -> tokio::sync::watch::Sender<HubSlot> {
        let (tx, mut rx) = tokio::sync::watch::channel::<HubSlot>(None);
        tokio::spawn(async move {
            let mut pub_state = HubVenuePublisher::default();
            while rx.changed().await.is_ok() {
                let latest = rx.borrow_and_update().clone();
                if let Some((bk, offers, sweep_ok)) = latest {
                    if let Some(batch) = pub_state.prepare_batch(&bk, offers.as_slice(), sweep_ok) {
                        if cfg.is_allowed(&bk, &batch.bookmaker) {
                            if send_hub_batch_with_ack(&client, &cfg, &batch).await.is_ok() {
                                pub_state.commit_ack(batch);
                            }
                        }
                    }
                }
            }
        });
        tx
    };

    macro_rules! spawn_actor {
        ($slug:expr, $c_ident:ident, $call:expr) => {{
            if enabled_book($slug) {
                let $c_ident = client.clone();
                let tr = tracker.clone();
                let st = store.clone();
                // Only books the Hub accepts get a publisher (Altenar / BetConstruct / OpenBet brands do not).
                let hub_tx = hub_cfg
                    .as_ref()
                    .filter(|cfg| hub_book_allowed(cfg, $slug))
                    .map(|cfg| spawn_hub_pusher(client.clone(), cfg.clone()));
                let ttx = telemetry_tx.clone();
                let sp = spool.clone();
                tokio::spawn(async move {
                    loop {
                        let res = $call.await;
                        let cycle_ms = res.telemetry.cycle_ms;
                        let sweep_ok = res.telemetry.errors_count == 0 && !res.offers.is_empty();
                        finish_book_cycle(res, &tr, &st, hub_tx.as_ref(), &ttx, sp.as_ref());
                        // Prevent 100%-CPU busy spin-loops on env-gated or instant-empty actors
                        if !sweep_ok && cycle_ms < 50.0 {
                            tokio::time::sleep(Duration::from_secs(60)).await;
                        } else if cycle_ms < 750.0 {
                            tokio::time::sleep(Duration::from_millis(750)).await;
                        }
                    }
                });
            }
        }};
    }

    macro_rules! spawn_paced_actor {
        ($slug:expr, $sleep_s:expr, $c_ident:ident, $call:expr) => {{
            if enabled_book($slug) {
                let $c_ident = client.clone();
                let tr = tracker.clone();
                let st = store.clone();
                let hub_tx = hub_cfg
                    .as_ref()
                    .filter(|cfg| hub_book_allowed(cfg, $slug))
                    .map(|cfg| spawn_hub_pusher(client.clone(), cfg.clone()));
                let ttx = telemetry_tx.clone();
                let sp = spool.clone();
                tokio::spawn(async move {
                    loop {
                        let res = $call.await;
                        finish_book_cycle(res, &tr, &st, hub_tx.as_ref(), &ttx, sp.as_ref());
                        tokio::time::sleep(Duration::from_secs($sleep_s)).await;
                    }
                });
            }
        }};
    }

    // Dual-lane FanDuel:
    //  1. Fast Tier-0 board lane (all 19 leagues every ~1.5-2.5s -> continuous live ML/Spread/Total ticks!)
    //  2. Deep all-tab event lane (top N live+upcoming events), paced per host, reusing the board lane's
    //     event list; reported under `/health` `lanes["fanduel:deep"]`.
    spawn_actor!("fanduel", c, scrape_fanduel(&c, 0));
    if enabled_book("fanduel") && fanduel_deep_events > 0 {
        // Own client = own HTTP/2 connection: a reset caused by the deep crawl cannot fail Tier-0 pages.
        let c_deep = build_http2_client();
        let tr = tracker.clone();
        let st = store.clone();
        let ttx = telemetry_tx.clone();
        let sp = spool.clone();
        tokio::spawn(async move {
            loop {
                let res = scrape_fanduel(&c_deep, fanduel_deep_events).await;
                let idle = res.offers.is_empty() && res.telemetry.cycle_ms < 50.0;
                finish_lane_cycle("fanduel:deep", res, &tr, &st, &ttx, sp.as_ref());
                if idle {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                } else {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        });
    }
    spawn_actor!("matchbook", c, scrape_matchbook(&c));
    spawn_actor!("kalshi", c, scrape_kalshi(&c));
    spawn_actor!("polymarket", c, scrape_polymarket(&c));
    spawn_actor!("betonline", c, scrape_betonline(&c));
    spawn_actor!("prophetx", c, scrape_prophetx(&c, 35));
    spawn_actor!("betopenly", c, scrape_betopenly(&c));
    spawn_actor!("bovada", c, scrape_bovada(&c));
    spawn_actor!("smarkets", c, scrape_smarkets(&c));
    spawn_actor!("underdog", c, scrape_underdog(&c));
    spawn_actor!("novig", c, scrape_novig(&c, 25));
    spawn_actor!("fliff", c, scrape_fliff(&c));
    spawn_actor!("betr_au", c, scrape_betr_au(&c));
    spawn_actor!("gemini_predictions", c, scrape_gemini(&c));
    spawn_actor!("manifold", c, scrape_manifold(&c));
    spawn_actor!("predictit", c, scrape_predictit(&c));
    spawn_actor!("lowvig", c, scrape_lowvig(&c));
    spawn_actor!("bookmaker", c, scrape_bookmaker(&c));
    spawn_actor!("betway", c, scrape_betway(&c));
    // DraftKings Direct Native (dkusaz, wreq Chrome137 TLS/HTTP2) dual-lane:
    //  1. Fast Tier-0 board lane: 20 league roots every ~3s (ML/Spread/Total/Puck Line/Run Line...)
    //  2. Deep all-tab event lane: top N live/upcoming events (props, milestones, alt lines)
    spawn_paced_actor!("draftkings", 3, c, scrape_draftkings_board(&c));
    if enabled_book("draftkings") && draftkings_deep_events > 0 {
        let c_deep = client.clone();
        let tr = tracker.clone();
        let st = store.clone();
        let ttx = telemetry_tx.clone();
        let sp = spool.clone();
        tokio::spawn(async move {
            loop {
                let res = scrape_draftkings_deep(&c_deep, draftkings_deep_events).await;
                let idle = res.offers.is_empty();
                finish_lane_cycle("draftkings:deep", res, &tr, &st, &ttx, sp.as_ref());
                if idle {
                    tokio::time::sleep(Duration::from_secs(90)).await;
                } else {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            }
        });
    }
    // Dedicated per-book Rust US-regulated modules (`reqwest + rustls` via budget-capped shared proxy cache; 60s check loop)
    // BetMGM Direct Native (Entain/bwin CDS, wreq Chrome137) dual-lane:
    //  1. Fast Tier-0 board lane: Filtered fixtures across all target competitions every ~3s
    //  2. Deep all-markets lane: offerMapping=All for selected comps (props, alts, game props)
    spawn_paced_actor!("betmgm", 3, c, scrape_betmgm_board(&c));
    if enabled_book("betmgm") && betmgm_deep_enabled {
        let c_deep = client.clone();
        let tr = tracker.clone();
        let st = store.clone();
        let ttx = telemetry_tx.clone();
        let sp = spool.clone();
        tokio::spawn(async move {
            loop {
                let res = scrape_betmgm_deep(&c_deep, 0).await;
                let idle = res.offers.is_empty();
                finish_lane_cycle("betmgm:deep", res, &tr, &st, &ttx, sp.as_ref());
                if idle {
                    tokio::time::sleep(Duration::from_secs(120)).await;
                } else {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
            }
        });
    }
    spawn_paced_actor!("hardrock", 60, c, scrape_hardrock(&c));
    spawn_paced_actor!("espnbet", 60, c, scrape_espnbet(&c));
    // Polite 35s cadence for PrizePicks partner-api (max-age=20 + RateLimit: 0 on bursts; isolated DFS never pushed to 2-way Hub)
    if enabled_book("prizepicks") {
        let c = client.clone();
        let tr = tracker.clone();
        let st = store.clone();
        let ttx = telemetry_tx.clone();
        let sp = spool.clone();
        tokio::spawn(async move {
            loop {
                let res = scrape_prizepicks(&c, 1000).await;
                finish_book_cycle(res, &tr, &st, None, &ttx, sp.as_ref());
                tokio::time::sleep(Duration::from_secs(35)).await;
            }
        });
    }
    let altenar_sem = Arc::new(tokio::sync::Semaphore::new(6));
    let bc_sem = Arc::new(tokio::sync::Semaphore::new(3));
    // Kambi: every request goes through one process-wide pacer (`kambi_gate`).
    //  - betrivers_az / betrivers_pa / ballybet: priority lane, a new cycle every 12 s;
    //  - the other 33 skins: staggered start, 3 at a time, 45-60 s (jittered) between cycles.
    let kambi_sem = Arc::new(tokio::sync::Semaphore::new(3));
    let mut secondary_started = 0u64;
    for skin in KAMBI_VERIFIED_SKINS {
        if !enabled_book(skin.book_name) {
            continue;
        }
        let sk = skin.clone();
        let priority = kambi_lane(sk.book_name) == Lane::Priority;
        let deep_n = if priority || matches!(sk.book_name, "betparx_pa" | "betuk") { 12 } else { 0 };
        let start_after = if priority {
            Duration::ZERO
        } else {
            secondary_started += 1;
            Duration::from_secs(20 + secondary_started * 4)
        };
        let c = client.clone();
        let tr = tracker.clone();
        let st = store.clone();
        let hub_tx = hub_cfg
            .as_ref()
            .filter(|cfg| hub_book_allowed(cfg, sk.book_name))
            .map(|cfg| spawn_hub_pusher(client.clone(), cfg.clone()));
        let ttx = telemetry_tx.clone();
        let sp = spool.clone();
        let sem = kambi_sem.clone();
        tokio::spawn(async move {
            let plan = KambiPlan::for_book(sk.book_name);
            let mut state = KambiSkinState::default();
            tokio::time::sleep(start_after).await;
            loop {
                let permit = if priority { None } else { sem.acquire().await.ok() };
                kambi_gate().wait_ready().await;
                let began = Instant::now();
                let res = scrape_kambi_skin(&c, &sk, deep_n, &plan, &mut state).await;
                drop(permit);
                finish_book_cycle(res, &tr, &st, hub_tx.as_ref(), &ttx, sp.as_ref());
                if priority {
                    // Never back-to-back: at least 3 s between cycles even when one ran long.
                    let rest = Duration::from_secs(12).saturating_sub(began.elapsed());
                    tokio::time::sleep(rest.max(Duration::from_secs(3))).await;
                } else {
                    let jitter_ms = u64::from(Utc::now().timestamp_subsec_nanos()) % 15_000;
                    tokio::time::sleep(Duration::from_millis(45_000 + jitter_ms)).await;
                }
            }
        });
    }
    for brand in ALTENAR_VERIFIED_BRANDS {
        let b = brand.clone();
        let sem = altenar_sem.clone();
        spawn_actor!(b.book_name, c, async {
            let _p = sem.acquire().await.ok();
            scrape_altenar_brand(&c, &b).await
        });
    }
    for site in BETCONSTRUCT_VERIFIED_SITES {
        let s = site.clone();
        let sem = bc_sem.clone();
        spawn_actor!(s.book_name, c, async {
            let _p = sem.acquire().await.ok();
            scrape_betconstruct_site(&c, &s).await
        });
    }
    for brand in OPENBET_GATEWAY_BRANDS {
        let b = brand.clone();
        spawn_actor!(b.book_name, c, scrape_openbet_gateway(&c, &b));
    }
    for brand in ENTAIN_CMS_BRANDS {
        let b = brand.clone();
        spawn_actor!(b.book_name, c, scrape_entain_cms(&c, &b));
    }

    serve_explorer_http(port, started_at, current_rss_mib, tracker, store, telemetry_tx, spool).await;
}

/// Latest offers handed to a book's Hub publisher (same `Arc` as the store holds).
type HubSlot = Option<(String, Arc<Vec<CanonicalOffer>>, bool)>;

fn hub_book_allowed(cfg: &HubPushConfig, slug: &str) -> bool {
    canonical_hub_bookmaker(slug).map_or(false, |bm| cfg.is_allowed(slug, bm))
}

/// Serializes each real price delta once (sending to live WS bus + lossless spool) and appends
/// first-seen opening snapshots to the lossless spool ONLY so even static props retain their open timestamp.
fn publish_deltas(
    deltas: &[PriceDelta],
    opens: &[(u64, u32)],
    offers: &[CanonicalOffer],
    ttx: &tokio::sync::broadcast::Sender<String>,
    spool: Option<&DeltaSpool>,
) {
    if deltas.is_empty() && opens.is_empty() {
        return;
    }
    let live = ttx.receiver_count() > 0;
    if !live && spool.is_none() {
        return;
    }
    let mut batch: Vec<SpoolLine> = Vec::with_capacity(if spool.is_some() { deltas.len() + opens.len() } else { 0 });
    for d in deltas {
        match serde_json::to_string(&delta_to_stream_frame(d)) {
            Ok(line) => {
                if spool.is_some() {
                    if live {
                        let _ = ttx.send(line.clone());
                    }
                    batch.push(SpoolLine { seq: d.seq, line });
                } else if live {
                    let _ = ttx.send(line);
                }
            }
            Err(_) => {
                if let Some(sp) = spool {
                    sp.stats.lost_lines.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
    if let Some(sp) = spool {
        for &(seq, idx) in opens {
            match open_frame_json(&offers[idx as usize], seq) {
                Ok(line) => batch.push(SpoolLine { seq, line }),
                Err(_) => {
                    sp.stats.lost_lines.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if !batch.is_empty() {
            sp.send(batch);
        }
    }
}

/// One completed book cycle: ledger ingest, delta publish, Hub hand-off, store + rolling stats, heartbeat.
fn finish_book_cycle(
    res: BookCycleResult,
    tr: &Mutex<DeltaTracker>,
    st: &Mutex<LiveFleetStore>,
    hub_tx: Option<&tokio::sync::watch::Sender<HubSlot>>,
    ttx: &tokio::sync::broadcast::Sender<String>,
    spool: Option<&DeltaSpool>,
) {
    let (deltas, opens, book_deltas_total) = {
        let mut t = tr.lock().unwrap();
        let (d, o) = t.ingest_with_opens(&res.offers);
        let tot = t.deltas_by_book.get(&res.telemetry.book).copied().unwrap_or(0);
        (d, o, tot)
    };
    publish_deltas(&deltas, &opens, &res.offers, ttx, spool);
    let sweep_ok = res.telemetry.errors_count == 0 && !res.offers.is_empty();
    let bk = res.telemetry.book.clone();
    let offers_len = res.offers.len();
    let cycle_ms = res.telemetry.cycle_ms;
    let errors_cnt = res.telemetry.errors_count;
    let offers = Arc::new(res.offers);
    if let Some(tx) = hub_tx {
        let _ = tx.send(Some((bk.clone(), offers.clone(), sweep_ok)));
    }
    let now = Utc::now().timestamp_millis();
    let (cyc_num, roll) = {
        let mut s = st.lock().unwrap();
        let n = {
            let e = s.cycles_by_book.entry(bk.clone()).or_insert(0);
            *e += 1;
            *e
        };
        let roll = {
            let rs = s.book_stats.entry(bk.clone()).or_default();
            rs.record(now, deltas.len() as u64, errors_cnt as u64, offers_len);
            rs.clone()
        };
        s.telemetry_by_book.insert(bk.clone(), res.telemetry);
        s.offers_by_book.insert(bk.clone(), offers);
        (n, roll)
    };
    if ttx.receiver_count() > 0 {
        let hb = BookHeartbeat {
            kind: "heartbeat",
            book: bk,
            ts_ms: now,
            cycles: cyc_num,
            offers: offers_len,
            cycle_ms,
            errors: errors_cnt,
            deltas_total: book_deltas_total,
            cycles_per_min: roll.cycles_per_min(),
            deltas_per_min: roll.deltas_per_min(),
            errors_total: roll.errors_total,
        };
        if let Ok(line) = serde_json::to_string(&hb) {
            let _ = ttx.send(line);
        }
    }
}

/// A secondary lane cycle (feeds the ledger and spool; its offers are not the book's board snapshot).
fn finish_lane_cycle(
    lane: &str,
    res: BookCycleResult,
    tr: &Mutex<DeltaTracker>,
    st: &Mutex<LiveFleetStore>,
    ttx: &tokio::sync::broadcast::Sender<String>,
    spool: Option<&DeltaSpool>,
) {
    let (deltas, opens) = tr.lock().unwrap().ingest_with_opens(&res.offers);
    publish_deltas(&deltas, &opens, &res.offers, ttx, spool);
    let now = Utc::now().timestamp_millis();
    let mut s = st.lock().unwrap();
    s.lane_stats
        .entry(lane.to_string())
        .or_default()
        .record(now, deltas.len() as u64, res.telemetry.errors_count as u64, res.offers.len());
    s.lane_telemetry.insert(lane.to_string(), res.telemetry);
}
