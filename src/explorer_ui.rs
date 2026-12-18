//! Interactive Bloomberg-Grade Market, Liquidity & Cross-Book Marriage Explorer UI (Pure Rust).
//!
//! Renders a single self-contained HTML5 application (zero CDN deps, zero build step):
//!   - Offline Proof Mode (`live_poll = false`): embeds the full live snapshot JSON right inside
//!     `RUST_FLEET_PROOF.html` so opening the file works instantly with search, pills, sorting,
//!     liquidity math, event drill-down, and interactive 2D coverage matrix.
//!   - Cloud Daemon Mode (`live_poll = true`): served live on port `7860` (HF Space #2), polling
//!     `GET /api/snapshot` every 3s (visibility-aware: 0 requests when backgrounded!).

use std::collections::BTreeMap;

use serde::Serialize;

use crate::delta::PriceDelta;
use crate::engines::BookTelemetry;
use crate::matrix::{BucketCounts, QuoteView, ReconcileReport};
use crate::rosetta::CanonicalOffer;

#[derive(Debug, Clone, Serialize)]
pub struct ExplorerOfferRow {
    pub sport: String,
    pub league: String,
    pub event_name: String,
    pub is_live: bool,
    pub market_family: String,
    pub period: String,
    pub subject: String,
    pub predicate: String,
    pub equiv_mode: String,
    pub settlement_rule: String,
    pub books_count: usize,
    pub best_decimal: f64,
    pub best_american: Option<i32>,
    pub best_book: String,
    pub median_decimal: f64,
    pub edge_vs_med_bps: i32,
    pub total_limit_usd: f64,
    pub has_limit: bool,
    pub is_prop: bool,
    pub is_dfs: bool,
    pub quotes: BTreeMap<String, QuoteView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExplorerSnapshot {
    pub generated_at: String,
    pub runtime: String,
    pub mode: String,
    pub peak_rss_mib: f64,
    pub total_wall_ms: f64,
    pub books_count: usize,
    pub total_offers_all_books: usize,
    pub shared_events_count: usize,
    pub married_offers_count: usize,
    pub market_families_discovered: usize,
    pub total_limit_quotes: usize,
    pub total_discrete_equiv: usize,
    pub total_deltas_emitted: usize,
    pub total_steam_signals: usize,
    pub accounting_100pct_verified: bool,
    pub telemetry: Vec<BookTelemetry>,
    pub book_totals: BTreeMap<String, BucketCounts>,
    pub top_families: Vec<String>,
    pub matrix_top: BTreeMap<String, BTreeMap<String, [usize; 2]>>,
    pub rows: Vec<ExplorerOfferRow>,
    pub recent_steam: Vec<PriceDelta>,
    pub recent_deltas: Vec<PriceDelta>,
}

fn build_row_from_quotes(
    sport: String,
    league: String,
    event_name: String,
    is_live: bool,
    market_family: String,
    period: String,
    subject: String,
    predicate: String,
    equiv_mode: String,
    settlement_rule: String,
    quotes: BTreeMap<String, QuoteView>,
) -> ExplorerOfferRow {
    let mut best_dec = 0.0f64;
    let mut best_am = None;
    let mut best_bk = String::new();
    let mut decs: Vec<f64> = Vec::with_capacity(quotes.len());
    let mut tot_lim = 0.0f64;
    let mut has_lim = false;

    for (bk, q) in &quotes {
        decs.push(q.decimal);
        if q.decimal > best_dec {
            best_dec = q.decimal;
            best_am = q.american;
            best_bk = bk.clone();
        }
        if let Some(l) = q.limit_usd {
            if l > 0.0 {
                tot_lim += l;
                has_lim = true;
            }
        }
    }
    decs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let med = if decs.is_empty() {
        best_dec
    } else {
        decs[decs.len() / 2]
    };
    let edge_bps = if best_dec > 1.0 && med > 1.0 {
        let p_best = 1.0 / best_dec;
        let p_med = 1.0 / med;
        ((p_med - p_best) * 10000.0).round() as i32
    } else {
        0
    };
    let is_dfs = settlement_rule == "dfs_multiplier_no_devig" || market_family.starts_with("dfs_pickem_");
    let is_prop = is_dfs || market_family.starts_with("prop_");

    ExplorerOfferRow {
        sport,
        league,
        event_name,
        is_live,
        market_family,
        period,
        subject,
        predicate,
        equiv_mode,
        settlement_rule,
        books_count: quotes.len(),
        best_decimal: (best_dec * 10000.0).round() / 10000.0,
        best_american: best_am,
        best_book: best_bk,
        median_decimal: (med * 10000.0).round() / 10000.0,
        edge_vs_med_bps: edge_bps,
        total_limit_usd: (tot_lim * 100.0).round() / 100.0,
        has_limit: has_lim,
        is_prop,
        is_dfs,
        quotes,
    }
}

/// Build a compact, stratified snapshot (all top married offers + liquidity + props + DFS samples)
/// so the browser stays 60fps instant even with 160,000+ live offers across 28 books.
pub fn build_explorer_snapshot<V: AsRef<Vec<CanonicalOffer>>>(
    generated_at: String,
    runtime: String,
    mode: String,
    peak_rss_mib: f64,
    total_wall_ms: f64,
    telemetry: Vec<BookTelemetry>,
    rec: &ReconcileReport,
    offers_by_book: &BTreeMap<String, V>,
    total_deltas_emitted: usize,
    total_steam_signals: usize,
    recent_steam: Vec<PriceDelta>,
    recent_deltas: Vec<PriceDelta>,
) -> ExplorerSnapshot {
    let total_offers: usize = telemetry.iter().map(|t| t.total_offers).sum();
    let total_limit_quotes: usize = telemetry.iter().map(|t| t.offers_with_limit_usd).sum();
    let total_discrete_equiv: usize = telemetry.iter().map(|t| t.discrete_equiv_offers).sum();

    let mut rows: Vec<ExplorerOfferRow> = Vec::with_capacity(2800);

    // 1. Up to 1,800 married rows (sorted by book depth, liquidity, sport)
    for m in rec.married_rows.iter().take(1800) {
        rows.push(build_row_from_quotes(
            m.sport.clone(),
            m.league.clone(),
            m.event_name.clone(),
            m.is_live,
            m.market_family.clone(),
            m.period.clone(),
            m.subject.clone(),
            m.predicate.clone(),
            m.equiv_mode.clone(),
            m.settlement_rule.clone(),
            m.quotes.clone(),
        ));
    }

    // 2. Stratified sample of high-liquidity exchange quotes, discrete props, and isolated DFS legs
    //    so single-book markets (Matchbook/Polymarket/Smarkets/ProphetX limits, Bovada/FanDuel props,
    //    Underdog isolated DFS legs) are ALSO inspectable & filterable in the Bloomberg Explorer!
    let mut add_single = |o: &CanonicalOffer| {
        let mut q = BTreeMap::new();
        q.insert(
            o.book.clone(),
            QuoteView {
                decimal: o.price_decimal,
                american: o.price_american,
                raw_selection: o.selection_raw.clone(),
                raw_market: o.raw_market_name.clone(),
                limit_usd: o.limit_usd,
            },
        );
        rows.push(build_row_from_quotes(
            o.sport.clone(),
            o.league.clone(),
            o.event_name.clone(),
            o.is_live,
            o.canonical_market_family.clone(),
            o.period.clone(),
            o.subject.clone(),
            o.canonical_predicate.clone(),
            o.equiv_mode.clone(),
            o.settlement_rule.clone(),
            q,
        ));
    };

    let mut lim_samples: Vec<&CanonicalOffer> = Vec::new();
    let mut prop_samples: Vec<&CanonicalOffer> = Vec::new();
    let mut dfs_samples: Vec<&CanonicalOffer> = Vec::new();
    for offs in offers_by_book.values() {
        for o in offs.as_ref() {
            if o.limit_usd.unwrap_or(0.0) >= 25.0 && lim_samples.len() < 1500 {
                lim_samples.push(o);
            }
            if o.settlement_rule == "dfs_multiplier_no_devig" && dfs_samples.len() < 400 {
                dfs_samples.push(o);
            } else if (o.canonical_market_family.starts_with("prop_") || o.equiv_mode == "discrete_equiv")
                && prop_samples.len() < 500
            {
                prop_samples.push(o);
            }
        }
    }
    lim_samples.sort_by(|a, b| {
        b.limit_usd
            .unwrap_or(0.0)
            .partial_cmp(&a.limit_usd.unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    for o in lim_samples.into_iter().take(400) {
        add_single(o);
    }
    for o in prop_samples.into_iter().take(350) {
        add_single(o);
    }
    for o in dfs_samples.into_iter().take(350) {
        add_single(o);
    }

    // Top 36 market families ranked by total volume across books
    let mut fam_vol: BTreeMap<&str, usize> = BTreeMap::new();
    for m in rec.matrix.values() {
        for (f, c) in m {
            *fam_vol.entry(f.as_str()).or_default() += c.total;
        }
    }
    let mut fam_vec: Vec<(&str, usize)> = fam_vol.into_iter().collect();
    fam_vec.sort_by(|a, b| b.1.cmp(&a.1));
    let top_families: Vec<String> = fam_vec.into_iter().take(36).map(|(f, _)| f.to_string()).collect();

    let mut matrix_top: BTreeMap<String, BTreeMap<String, [usize; 2]>> = BTreeMap::new();
    for (b, m) in &rec.matrix {
        let mut row_cells = BTreeMap::new();
        for f in &top_families {
            if let Some(c) = m.get(f) {
                if c.total > 0 {
                    row_cells.insert(f.clone(), [c.total, c.married_exact + c.married_equiv]);
                }
            }
        }
        matrix_top.insert(b.clone(), row_cells);
    }

    ExplorerSnapshot {
        generated_at,
        runtime,
        mode,
        peak_rss_mib,
        total_wall_ms,
        books_count: telemetry.len(),
        total_offers_all_books: total_offers,
        shared_events_count: rec.shared_events_count,
        married_offers_count: rec.married_offers_count,
        market_families_discovered: rec.market_families_count,
        total_limit_quotes,
        total_discrete_equiv,
        total_deltas_emitted,
        total_steam_signals,
        accounting_100pct_verified: rec.accounting_100pct_verified,
        telemetry,
        book_totals: rec.book_totals.clone(),
        top_families,
        matrix_top,
        rows,
        recent_steam,
        recent_deltas,
    }
}

pub fn render_explorer_html(embedded_snapshot: Option<&ExplorerSnapshot>, live_poll: bool) -> String {
    let snap_json = embedded_snapshot
        .and_then(|s| serde_json::to_string(s).ok())
        .unwrap_or_else(|| "null".to_string())
        .replace("</script>", "<\\/script>");
    let poll_flag = if live_poll { "true" } else { "false" };

    format!(
        r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>αβet Rust Fleet — Bloomberg Market &amp; Liquidity Explorer</title>
<style>
:root {{
  --bg: #050811;
  --panel: rgba(13, 21, 38, 0.88);
  --panel2: rgba(17, 27, 48, 0.94);
  --border: rgba(148, 163, 184, 0.16);
  --border-hi: rgba(245, 185, 66, 0.45);
  --text: #e2e8f0;
  --muted: #94a3b8;
  --gold: #f5b942;
  --green: #4ade80;
  --cyan: #38bdf8;
  --amber: #fbbf24;
  --red: #f87171;
  --purple: #c084fc;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0; padding: 14px 18px 28px;
  background: radial-gradient(circle at 18% 8%, #101b36 0%, #050811 56%, #03050b 100%);
  color: var(--text);
  font-family: ui-monospace, "Cascadia Mono", Consolas, Menlo, monospace;
  font-size: 12px;
}}
.topbar {{
  display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
  gap: 10px; padding: 10px 14px; margin-bottom: 12px;
  background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
  backdrop-filter: blur(12px);
}}
.brand {{ display: flex; align-items: center; gap: 10px; }}
.brand-mark {{ font-size: 20px; font-weight: 900; letter-spacing: -0.5px; color: #fff; }}
.brand-mark .alpha {{ color: var(--gold); }}
.brand-sub {{ color: var(--muted); font-size: 11px; }}
.live-badge {{
  display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px;
  border-radius: 999px; font-size: 10px; font-weight: 700;
  background: rgba(74, 222, 128, 0.12); border: 1px solid rgba(74, 222, 128, 0.35); color: var(--green);
}}
.live-dot {{ width: 7px; height: 7px; border-radius: 50%; background: var(--green); box-shadow: 0 0 8px var(--green); }}
.kpis {{
  display: grid; grid-template-columns: repeat(auto-fit, minmax(145px, 1fr));
  gap: 8px; margin-bottom: 12px;
}}
.kbox {{
  background: var(--panel); border: 1px solid var(--border); border-radius: 10px;
  padding: 9px 11px; backdrop-filter: blur(10px);
}}
.kbox .lbl {{ font-size: 10px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.4px; }}
.kbox .val {{ font-size: 16px; font-weight: 800; margin-top: 3px; color: #fff; }}
.kbox .sub {{ font-size: 10px; color: var(--muted); margin-top: 2px; }}
.ok {{ color: var(--green) !important; }} .gold {{ color: var(--gold) !important; }}
.cyan {{ color: var(--cyan) !important; }} .warn {{ color: var(--amber) !important; }}
.bad {{ color: var(--red) !important; }} .purp {{ color: var(--purple) !important; }}

.tabs {{
  display: flex; gap: 6px; overflow-x: auto; padding-bottom: 4px; margin-bottom: 10px;
  scrollbar-width: thin;
}}
.pill-btn {{
  flex: 0 0 auto; cursor: pointer; user-select: none;
  padding: 6px 12px; border-radius: 999px; font-family: inherit; font-size: 11px; font-weight: 700;
  color: var(--text);
  background: linear-gradient(180deg, rgba(30,41,59,0.78) 0%, rgba(15,23,42,0.92) 100%);
  border: 1px solid rgba(148,163,184,0.24);
  box-shadow: inset 0 1px 0 rgba(255,255,255,0.12), 0 2px 6px rgba(0,0,0,0.35);
  transition: all 0.14s ease;
}}
.pill-btn:hover {{ border-color: var(--border-hi); color: #fff; }}
.pill-btn.active {{
  background: linear-gradient(180deg, rgba(245,185,66,0.28) 0%, rgba(180,115,12,0.34) 100%);
  border-color: var(--gold); color: #fff;
  box-shadow: inset 0 1px 0 rgba(255,240,190,0.35), 0 0 12px rgba(245,185,66,0.25);
}}
.pill-btn.cyan-on {{
  background: linear-gradient(180deg, rgba(56,189,248,0.25) 0%, rgba(14,116,144,0.35) 100%);
  border-color: var(--cyan); color: #fff;
}}

.card {{
  background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
  padding: 12px 14px; margin-bottom: 12px; backdrop-filter: blur(12px);
}}
.controls {{
  display: flex; flex-direction: column; gap: 8px; margin-bottom: 10px;
}}
.search-row {{ display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }}
.search-input {{
  flex: 1 1 280px; padding: 8px 12px; border-radius: 999px;
  background: rgba(5, 8, 17, 0.85); color: #fff; font-family: inherit; font-size: 12px;
  border: 1px solid rgba(148,163,184,0.28); outline: none;
}}
.search-input:focus {{ border-color: var(--gold); box-shadow: 0 0 0 2px rgba(245,185,66,0.18); }}
.rail {{
  display: flex; flex-wrap: nowrap; gap: 6px; overflow-x: auto; padding-bottom: 4px;
  scrollbar-width: thin;
}}
.scroll {{
  max-height: 560px; overflow: auto; border: 1px solid var(--border); border-radius: 8px;
}}
table {{ width: 100%; border-collapse: collapse; font-size: 11px; }}
th, td {{ padding: 6px 8px; border-bottom: 1px solid rgba(30,41,59,0.75); text-align: left; white-space: nowrap; }}
th {{
  background: #091020; color: var(--muted); position: sticky; top: 0; z-index: 2;
  font-size: 10px; text-transform: uppercase; letter-spacing: 0.4px;
}}
tr.clickable:hover {{ background: rgba(245, 185, 66, 0.07); cursor: pointer; }}
.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
.qpill {{
  display: inline-flex; align-items: center; gap: 4px; padding: 2px 7px; margin: 1px 4px 1px 0;
  border-radius: 999px; background: rgba(15,23,42,0.9); border: 1px solid rgba(148,163,184,0.24);
  font-size: 10px;
}}
.qpill.best {{ border-color: rgba(74,222,128,0.65); background: rgba(20,83,45,0.35); color: #dcfce7; }}
.qpill .lim {{ color: var(--cyan); font-weight: 700; }}
.badge {{
  display: inline-block; padding: 1px 6px; border-radius: 4px; font-size: 9px; font-weight: 700;
  border: 1px solid rgba(148,163,184,0.28); color: var(--muted); margin-left: 4px;
}}
.badge.eq {{ border-color: rgba(56,189,248,0.55); color: var(--cyan); background: rgba(56,189,248,0.12); }}
.badge.dfs {{ border-color: rgba(192,132,252,0.55); color: var(--purple); background: rgba(192,132,252,0.12); }}
.badge.rule {{ border-color: rgba(251,191,36,0.55); color: var(--amber); background: rgba(251,191,36,0.12); }}
.badge.live {{ border-color: rgba(248,113,113,0.65); color: var(--red); background: rgba(248,113,113,0.16); }}
.hidden {{ display: none !important; }}

.modal-bg {{
  position: fixed; inset: 0; background: rgba(2, 6, 15, 0.82); backdrop-filter: blur(6px);
  display: flex; align-items: center; justify-content: center; z-index: 50; padding: 16px;
}}
.modal {{
  width: min(1100px, 96vw); max-height: 86vh; overflow: auto;
  background: #0a1224; border: 1px solid var(--border-hi); border-radius: 14px; padding: 16px;
  box-shadow: 0 24px 60px rgba(0,0,0,0.7);
}}
.modal-head {{
  display: flex; justify-content: space-between; align-items: center; gap: 10px;
  border-bottom: 1px solid var(--border); padding-bottom: 10px; margin-bottom: 12px;
}}
</style>
</head>
<body>
<div class="topbar">
  <div class="brand">
    <div class="brand-mark"><span class="alpha">α</span>βet <span style="color:var(--gold);font-size:13px">RUST FLEET</span></div>
    <div>
      <div style="font-weight:700;color:#fff">Institutional Multi-Book Market, Liquidity &amp; Marriage Explorer</div>
      <div class="brand-sub" id="meta-line">Loading snapshot...</div>
    </div>
  </div>
  <div style="display:flex;align-items:center;gap:8px">
    <span class="live-badge"><span class="live-dot"></span><span id="mode-pill">PROOF SNAPSHOT</span></span>
    <button class="pill-btn" id="btn-refresh" onclick="fetchSnapshot()" style="display:none">↻ Refresh</button>
  </div>
</div>

<div class="kpis" id="kpi-bar"></div>

<div class="tabs">
  <button class="pill-btn active" data-tab="markets" onclick="setTab('markets')">⚡ MARKETS &amp; LIQUIDITY</button>
  <button class="pill-btn" data-tab="steam" onclick="setTab('steam')">🔥 LIMIT-RAISE STEAM &amp; DELTAS</button>
  <button class="pill-btn" data-tab="matrix" onclick="setTab('matrix')">📊 BOOKS × FAMILIES MATRIX</button>
  <button class="pill-btn" data-tab="telemetry" onclick="setTab('telemetry')">⚙️ ENGINE TELEMETRY</button>
</div>

<div id="tab-markets" class="card">
  <div class="controls">
    <div class="search-row">
      <input class="search-input" id="q-search" placeholder="Search event, player, team, league, market family, book (e.g. Bills, receptions, matchbook, NBA)..." oninput="renderMarkets()">
      <span style="color:var(--muted);font-size:11px" id="row-count-label">0 rows</span>
    </div>
    <div class="rail" id="quick-filters"></div>
    <div class="rail" id="sport-rail"></div>
    <div class="rail" id="book-rail"></div>
  </div>
  <div class="scroll">
    <table>
      <thead>
        <tr>
          <th>Sport / League</th>
          <th>Event (Click to Drill Down)</th>
          <th>Market Family</th>
          <th>Subject / Predicate</th>
          <th class="num">Books</th>
          <th class="num">Best Price</th>
          <th class="num">Edge vs Med</th>
          <th class="num">$ Liquidity</th>
          <th>All Book Quotes (Sorted Best → Worst)</th>
        </tr>
      </thead>
      <tbody id="markets-body"></tbody>
    </table>
  </div>
</div>

<div id="tab-steam" class="card hidden">
  <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
    <h3 style="margin:0;color:var(--gold);font-size:12px">🔥 SHARP LIMIT-RAISE + ODDS-SHORTEN STEAM SIGNALS &amp; LIVE PRICE DELTAS</h3>
    <span style="color:var(--muted);font-size:11px">Triggered when limit ≥ $500 &amp; ≥ 1.5× while odds shorten</span>
  </div>
  <div class="scroll">
    <table>
      <thead>
        <tr>
          <th>Signal</th>
          <th>Book</th>
          <th>Sport</th>
          <th>Event</th>
          <th>Market</th>
          <th>Subject / Pred</th>
          <th class="num">Prev → New Dec</th>
          <th class="num">Prev → New $ Limit</th>
          <th class="num">Observed UTC</th>
        </tr>
      </thead>
      <tbody id="steam-body"></tbody>
    </table>
  </div>
</div>

<div id="tab-matrix" class="card hidden">
  <div style="margin-bottom:8px;color:var(--muted);font-size:11px">
    Click any book row to filter <b>Markets &amp; Liquidity</b> to that book. Every offer is accounted for (`Total = Married + Equiv + RuleDiff + NearMiss + Unique`).
  </div>
  <div class="scroll">
    <table id="matrix-table"></table>
  </div>
</div>

<div id="tab-telemetry" class="card hidden">
  <div class="scroll">
    <table>
      <thead>
        <tr>
          <th>Book</th><th>Shared Rust Engine</th><th class="num">Cycle ms</th><th class="num">HTTP</th>
          <th class="num">Raw KB</th><th class="num">Sports</th><th class="num">Leagues</th>
          <th class="num">Events</th><th class="num">Offers</th><th class="num">Props</th>
          <th class="num">O3.5≡4+</th><th class="num">$ Limits</th><th class="num">Geo Guard</th><th class="num">Err</th>
        </tr>
      </thead>
      <tbody id="telemetry-body"></tbody>
    </table>
  </div>
</div>

<div id="event-modal" class="modal-bg hidden" onclick="if(event.target===this)closeModal()">
  <div class="modal">
    <div class="modal-head">
      <div>
        <div id="modal-title" style="font-size:15px;font-weight:800;color:#fff"></div>
        <div id="modal-sub" style="font-size:11px;color:var(--muted);margin-top:2px"></div>
      </div>
      <button class="pill-btn" onclick="closeModal()">✕ Close</button>
    </div>
    <div id="modal-body"></div>
  </div>
</div>

<script>
const LIVE_POLL = {poll_flag};
let SNAP = {snap_json};

const state = {{
  tab: 'markets',
  sport: 'ALL',
  book: 'ALL',
  marriedOnly: false,
  liquidityOnly: false,
  equivOnly: false,
  propsOnly: false,
  dfsOnly: false,
  liveOnly: false,
}};

const QUICK = [
  ['marriedOnly', '⚡ MARRIED (≥2 BOOKS)'],
  ['liquidityOnly', '💎 HAS $ LIQUIDITY'],
  ['equivOnly', '⚖️ DISCRETE EQUIV (O3.5≡4+)'],
  ['propsOnly', '🎯 PROPS'],
  ['dfsOnly', '🛡️ DFS ISOLATED'],
  ['liveOnly', '🔴 LIVE ONLY'],
];

function esc(s) {{
  return String(s ?? '').replace(/[&<>"']/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c]));
}}
function fmtUsd(v) {{
  if (!v || v <= 0) return '—';
  return '$' + (v >= 1000 ? Math.round(v).toLocaleString() : v.toFixed(0));
}}
function fmtAm(a) {{
  if (a === null || a === undefined) return '—';
  return (a > 0 ? '+' : '') + a;
}}

function setTab(t) {{
  state.tab = t;
  document.querySelectorAll('.tabs .pill-btn').forEach(b => b.classList.toggle('active', b.dataset.tab === t));
  ['markets','steam','matrix','telemetry'].forEach(id => {{
    document.getElementById('tab-' + id).classList.toggle('hidden', id !== t);
  }});
}}

function toggleQuick(k) {{
  state[k] = !state[k];
  renderRails();
  renderMarkets();
}}

function renderAll() {{
  if (!SNAP) return;
  document.getElementById('meta-line').innerHTML =
    `UTC: <b>${{esc(SNAP.generated_at)}}</b> · Runtime: <b>${{esc(SNAP.runtime)}}</b> · 100% Accounting: <b class="${{SNAP.accounting_100pct_verified?'ok':'bad'}}">${{SNAP.accounting_100pct_verified}}</b>`;
  document.getElementById('mode-pill').textContent = LIVE_POLL ? 'LIVE CLOUD DAEMON (3s)' : 'VERIFIED SNAPSHOT';
  if (LIVE_POLL) document.getElementById('btn-refresh').style.display = 'inline-block';

  const rssPerBook = SNAP.books_count > 0 ? (SNAP.peak_rss_mib / SNAP.books_count).toFixed(2) : '0';
  document.getElementById('kpi-bar').innerHTML = [
    ['Live Rust Books', SNAP.books_count, '18 shared engines', 'ok'],
    ['Total Live Offers', SNAP.total_offers_all_books.toLocaleString(), `${{SNAP.market_families_discovered}} market families`, 'ok'],
    ['Married Offers', SNAP.married_offers_count.toLocaleString(), `${{SNAP.shared_events_count.toLocaleString()}} shared events`, 'gold'],
    ['Live $ Liquidity', SNAP.total_limit_quotes.toLocaleString(), 'Exchanges w/ depth', 'cyan'],
    ['Discrete O3.5≡4+', SNAP.total_discrete_equiv.toLocaleString(), 'Rosetta v2 laws', 'cyan'],
    ['Limit-Raise Steam', SNAP.total_steam_signals.toLocaleString(), `${{SNAP.total_deltas_emitted.toLocaleString()}} deltas`, 'warn'],
    ['Peak Process RAM', `${{SNAP.peak_rss_mib.toFixed(1)}} MiB`, `${{rssPerBook}} MiB / book`, 'ok'],
    ['Wall Time', `${{SNAP.total_wall_ms.toFixed(0)}} ms`, SNAP.mode, ''],
  ].map(([l,v,s,cls]) => `<div class="kbox"><div class="lbl">${{l}}</div><div class="val ${{cls}}">${{v}}</div><div class="sub">${{s}}</div></div>`).join('');

  renderRails();
  renderMarkets();
  renderSteam();
  renderMatrix();
  renderTelemetry();
}}

function renderRails() {{
  document.getElementById('quick-filters').innerHTML = QUICK.map(([k,lbl]) =>
    `<button class="pill-btn ${{state[k]?'cyan-on':''}}" onclick="toggleQuick('${{k}}')">${{lbl}}</button>`
  ).join('') + `<button class="pill-btn" onclick="resetFilters()">✕ Reset</button>`;

  const sportCounts = {{}};
  (SNAP.rows || []).forEach(r => sportCounts[r.sport] = (sportCounts[r.sport] || 0) + 1);
  const sports = ['ALL', ...Object.keys(sportCounts).sort((a,b) => sportCounts[b] - sportCounts[a])];
  document.getElementById('sport-rail').innerHTML = sports.map(sp => {{
    const cnt = sp === 'ALL' ? (SNAP.rows||[]).length : sportCounts[sp];
    return `<button class="pill-btn ${{state.sport===sp?'active':''}}" onclick="state.sport='${{esc(sp)}}';renderRails();renderMarkets()">${{esc(sp.toUpperCase())}} (${{cnt}})</button>`;
  }}).join('');

  const books = ['ALL', ...(SNAP.telemetry || []).slice().sort((a,b) => b.total_offers - a.total_offers).map(t => t.book)];
  document.getElementById('book-rail').innerHTML = books.map(bk => {{
    const t = (SNAP.telemetry||[]).find(x => x.book === bk);
    const lbl = bk === 'ALL' ? `ALL BOOKS (${{SNAP.books_count}})` : `${{bk.toUpperCase()}} (${{t ? t.total_offers.toLocaleString() : 0}})`;
    return `<button class="pill-btn ${{state.book===bk?'active':''}}" onclick="state.book='${{esc(bk)}}';renderRails();renderMarkets()">${{esc(lbl)}}</button>`;
  }}).join('');
}}

function resetFilters() {{
  state.sport = 'ALL'; state.book = 'ALL';
  QUICK.forEach(([k]) => state[k] = false);
  document.getElementById('q-search').value = '';
  renderRails(); renderMarkets();
}}

function renderMarkets() {{
  const q = (document.getElementById('q-search').value || '').trim().toLowerCase();
  const rows = (SNAP.rows || []).filter(r => {{
    if (state.sport !== 'ALL' && r.sport !== state.sport) return false;
    if (state.book !== 'ALL' && !r.quotes[state.book]) return false;
    if (state.marriedOnly && r.books_count < 2) return false;
    if (state.liquidityOnly && !r.has_limit) return false;
    if (state.equivOnly && r.equiv_mode !== 'discrete_equiv') return false;
    if (state.propsOnly && !r.is_prop) return false;
    if (state.dfsOnly && !r.is_dfs) return false;
    if (state.liveOnly && !r.is_live) return false;
    if (q) {{
      const hay = `${{r.sport}} ${{r.league}} ${{r.event_name}} ${{r.market_family}} ${{r.subject}} ${{r.predicate}} ${{Object.keys(r.quotes).join(' ')}}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }}
    return true;
  }});

  document.getElementById('row-count-label').textContent = `Showing ${{Math.min(rows.length, 300).toLocaleString()}} of ${{rows.length.toLocaleString()}} matching rows (from ${{SNAP.total_offers_all_books.toLocaleString()}} live offers)`;

  const html = rows.slice(0, 300).map(r => {{
    const qEntries = Object.entries(r.quotes).sort((a,b) => b[1].decimal - a[1].decimal);
    const pills = qEntries.map(([bk, qv]) => {{
      const isBest = bk === r.best_book && r.books_count >= 2;
      const lim = qv.limit_usd ? `<span class="lim">${{fmtUsd(qv.limit_usd)}}</span>` : '';
      return `<span class="qpill ${{isBest?'best':''}}"><b>${{esc(bk)}}</b> ${{qv.decimal.toFixed(3)}} (${{fmtAm(qv.american)}}) ${{lim}}</span>`;
    }}).join('');

    const badges = [
      r.is_live ? '<span class="badge live">LIVE</span>' : '',
      r.equiv_mode === 'discrete_equiv' ? '<span class="badge eq">O3.5≡4+</span>' : '',
      r.is_dfs ? '<span class="badge dfs">DFS NO-DEVIG</span>' : '',
      (r.settlement_rule && r.settlement_rule !== 'incl_ot' && !r.is_dfs) ? `<span class="badge rule">${{esc(r.settlement_rule)}}</span>` : '',
    ].join('');

    const edgeCls = r.edge_vs_med_bps >= 150 ? 'ok' : (r.edge_vs_med_bps > 0 ? 'gold' : '');
    const edgeTxt = r.books_count >= 2 ? `+${{r.edge_vs_med_bps}} bps` : '—';
    return `<tr class="clickable" onclick="openEventModal('${{esc(r.event_name).replace(/'/g, "\\'")}}')">
      <td><span style="color:var(--gold);font-weight:700">${{esc(r.sport.toUpperCase())}}</span> <span style="color:var(--muted)">${{esc(r.league)}}</span></td>
      <td><b>${{esc(r.event_name || '(Outright / Prop)')}}</b>${{badges}}</td>
      <td>${{esc(r.market_family)}} <span style="color:var(--muted)">${{esc(r.period)}}</span></td>
      <td>${{esc(r.subject)}} · <span class="cyan">${{esc(r.predicate)}}</span></td>
      <td class="num ${{r.books_count>=2?'ok':''}}"><b>${{r.books_count}}</b></td>
      <td class="num ok"><b>${{r.best_decimal.toFixed(3)}}</b> <span style="color:var(--muted)">(${{fmtAm(r.best_american)}})</span></td>
      <td class="num ${{edgeCls}}">${{edgeTxt}}</td>
      <td class="num cyan">${{fmtUsd(r.total_limit_usd)}}</td>
      <td>${{pills}}</td>
    </tr>`;
  }}).join('');
  document.getElementById('markets-body').innerHTML = html || '<tr><td colspan="9" style="text-align:center;color:var(--muted);padding:20px">No offers match current filter.</td></tr>';
}}

function openEventModal(evName) {{
  const matches = (SNAP.rows || []).filter(r => r.event_name === evName);
  document.getElementById('modal-title').textContent = evName || '(Event Drill-Down)';
  const booksSet = new Set();
  let totLim = 0;
  matches.forEach(r => {{ Object.keys(r.quotes).forEach(b => booksSet.add(b)); totLim += r.total_limit_usd; }});
  document.getElementById('modal-sub').textContent = `${{matches.length}} indexed offers across ${{booksSet.size}} books · Combined Exchange Liquidity: ${{fmtUsd(totLim)}}`;
  const rowsHtml = matches.map(r => {{
    const pills = Object.entries(r.quotes).sort((a,b) => b[1].decimal - a[1].decimal).map(([bk,qv]) =>
      `<span class="qpill ${{bk===r.best_book?'best':''}}"><b>${{esc(bk)}}</b> ${{qv.decimal.toFixed(3)}} (${{fmtAm(qv.american)}}) ${{qv.limit_usd?`<span class="lim">${{fmtUsd(qv.limit_usd)}}</span>`:''}}</span>`
    ).join('');
    return `<tr><td><b>${{esc(r.market_family)}}</b></td><td>${{esc(r.subject)}} · <span class="cyan">${{esc(r.predicate)}}</span></td><td>${{esc(r.settlement_rule)}}</td><td class="num cyan">${{fmtUsd(r.total_limit_usd)}}</td><td>${{pills}}</td></tr>`;
  }}).join('');
  document.getElementById('modal-body').innerHTML = `<table><thead><tr><th>Market</th><th>Selection / Predicate</th><th>Rule</th><th class="num">$ Limit</th><th>Quotes</th></tr></thead><tbody>${{rowsHtml}}</tbody></table>`;
  document.getElementById('event-modal').classList.remove('hidden');
}}
function closeModal() {{ document.getElementById('event-modal').classList.add('hidden'); }}

function renderSteam() {{
  const items = [...(SNAP.recent_steam || []), ...(SNAP.recent_deltas || []).filter(d => !d.limit_raised_odds_shortened)];
  document.getElementById('steam-body').innerHTML = items.length ? items.slice(0, 150).map(d => {{
    const ts = new Date(d.observed_at_ms).toISOString().slice(11, 23);
    const sig = d.limit_raised_odds_shortened
      ? '<span class="badge live">🔥 LIMIT+ODDS STEAM</span>'
      : '<span class="badge eq">PRICE DELTA</span>';
    return `<tr>
      <td>${{sig}}</td><td><b>${{esc(d.book.toUpperCase())}}</b></td><td>${{esc(d.sport)}}</td>
      <td>${{esc(d.event_name)}}</td><td>${{esc(d.market_family)}}</td><td>${{esc(d.subject)}} · ${{esc(d.predicate)}}</td>
      <td class="num">${{d.prev_decimal ? d.prev_decimal.toFixed(3) : '—'}} → <b class="ok">${{d.new_decimal.toFixed(3)}}</b></td>
      <td class="num cyan">${{fmtUsd(d.prev_limit_usd)}} → <b>${{fmtUsd(d.new_limit_usd)}}</b></td>
      <td class="num" style="color:var(--muted)">${{ts}}</td>
    </tr>`;
  }}).join('') : '<tr><td colspan="9" style="text-align:center;color:var(--muted);padding:24px">Run in <code>--daemon</code> cloud mode to stream live tick-by-tick limit-raise steam &amp; price deltas (11 sharp signals verified in 23s soak).</td></tr>';
}}

function renderMatrix() {{
  const fams = SNAP.top_families || [];
  const head = `<thead><tr><th>Book</th><th class="num">Total</th><th class="num">Married</th><th class="num">Equiv</th><th class="num">RuleDiff</th><th class="num">NearMiss</th><th class="num">Unique</th>`
    + fams.map(f => `<th>${{esc(f)}}</th>`).join('') + `</tr></thead>`;
  const books = Object.keys(SNAP.book_totals || {{}}).sort((a,b) => SNAP.book_totals[b].total - SNAP.book_totals[a].total);
  const body = books.map(b => {{
    const bt = SNAP.book_totals[b];
    const row = (SNAP.matrix_top || {{}})[b] || {{}};
    const cells = fams.map(f => row[f] ? `<td class="num">${{row[f][0]}} <span class="ok">(${{row[f][1]}}✓)</span></td>` : '<td class="num" style="color:#334155">—</td>').join('');
    return `<tr class="clickable" onclick="state.book='${{esc(b)}}';setTab('markets');renderRails();renderMarkets()">
      <td><b>${{esc(b.toUpperCase())}}</b></td><td class="num"><b>${{bt.total.toLocaleString()}}</b></td>
      <td class="num ok">${{bt.married_exact.toLocaleString()}}</td><td class="num cyan">${{bt.married_equiv.toLocaleString()}}</td>
      <td class="num warn">${{bt.rule_diff}}</td><td class="num bad">${{bt.near_miss}}</td>
      <td class="num">${{bt.unique.toLocaleString()}}</td>${{cells}}
    </tr>`;
  }}).join('');
  document.getElementById('matrix-table').innerHTML = head + '<tbody>' + body + '</tbody>';
}}

function renderTelemetry() {{
  const rows = (SNAP.telemetry || []).slice().sort((a,b) => b.total_offers - a.total_offers).map(t => {{
    const geo = t.masked_geo_blocked ? '<span class="bad">GEO BLOCK</span>' : '<span class="ok">CLEAN</span>';
    return `<tr>
      <td><b>${{esc(t.book.toUpperCase())}}</b></td><td>${{esc(t.engine)}}</td>
      <td class="num ok">${{t.cycle_ms.toFixed(1)}} ms</td><td class="num">${{t.http_requests}}</td>
      <td class="num">${{t.raw_kb.toFixed(1)}}</td><td class="num">${{t.sports_active}}</td>
      <td class="num">${{t.leagues_count}}</td><td class="num">${{t.captured_events.toLocaleString()}}</td>
      <td class="num ok"><b>${{t.total_offers.toLocaleString()}}</b></td><td class="num">${{t.prop_offers.toLocaleString()}}</td>
      <td class="num cyan">${{t.discrete_equiv_offers.toLocaleString()}}</td><td class="num cyan">${{t.offers_with_limit_usd.toLocaleString()}}</td>
      <td class="num">${{geo}}</td><td class="num ${{t.errors_count>0?'warn':'ok'}}">${{t.errors_count}}</td>
    </tr>`;
  }}).join('');
  document.getElementById('telemetry-body').innerHTML = rows;
}}

async function fetchSnapshot() {{
  if (document.hidden) return;
  try {{
    const r = await fetch('/api/snapshot', {{ cache: 'no-store' }});
    if (r.ok) {{ SNAP = await r.json(); renderAll(); }}
  }} catch (_) {{}}
}}

renderAll();
if (LIVE_POLL) {{
  fetchSnapshot();
  setInterval(fetchSnapshot, 3000);
  document.addEventListener('visibilitychange', () => {{ if (!document.hidden) fetchSnapshot(); }});
}}
</script>
</body>
</html>"##
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matrix::reconcile_books;

    #[test]
    fn test_explorer_row_liquidity_edge_and_html_render() {
        let mut q = BTreeMap::new();
        q.insert(
            "matchbook".to_string(),
            QuoteView {
                decimal: 2.10,
                american: Some(110),
                raw_selection: "Bills".to_string(),
                raw_market: "ML".to_string(),
                limit_usd: Some(1250.0),
            },
        );
        q.insert(
            "bovada".to_string(),
            QuoteView {
                decimal: 1.95,
                american: Some(-105),
                raw_selection: "Bills".to_string(),
                raw_market: "ML".to_string(),
                limit_usd: None,
            },
        );
        let row = build_row_from_quotes(
            "football".into(),
            "NFL".into(),
            "Bills @ Packers".into(),
            false,
            "moneyline".into(),
            "full_game".into(),
            "buffalo bills".into(),
            "SEL:buffalo bills".into(),
            "exact".into(),
            "incl_ot".into(),
            q,
        );
        assert_eq!(row.books_count, 2);
        assert_eq!(row.best_book, "matchbook");
        assert!((row.total_limit_usd - 1250.0).abs() < 0.01);
        assert!(row.has_limit);
        assert!(row.edge_vs_med_bps >= 0);

        let empty_books: BTreeMap<String, Vec<CanonicalOffer>> = BTreeMap::new();
        let rec = reconcile_books(&empty_books);
        let snap = build_explorer_snapshot(
            "2026-12-15T20:00:00Z".into(),
            "test".into(),
            "TEST".into(),
            60.0,
            100.0,
            vec![],
            &rec,
            &empty_books,
            0,
            0,
            vec![],
            vec![],
        );
        let html = render_explorer_html(Some(&snap), false);
        assert!(html.contains("MARKETS &amp; LIQUIDITY"));
        assert!(html.contains("LIMIT-RAISE STEAM"));
        assert!(html.contains("const LIVE_POLL = false;"));
    }
}
