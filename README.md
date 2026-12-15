# `abet-scraper-fleet` — Cloud-Native Pure-Rust Zero-Sleep Sportsbook & Exchange Fleet

Institutional-grade, zero-sleep, modular **Linux Rust (`tokio` + HTTP/2 keep-alive + `rustls` + `rosetta-core`)** odds scraper & cross-book marriage fleet designed to run 24/7 in the cloud (`$0/mo` on HuggingFace Docker Space #2 `2 vCPU / 16 GB RAM`, or any unmetered Linux VPS) pushing gzip-compressed delta-only ticks straight into our 16 GB Rust Hub.

## Measured Live Performance (28 Concurrent Books — 2026-12-15)
- **27× less RAM per book than Python:** **`66.52 MiB` peak RSS for ALL 28 zero-sleep books combined = `2.38 MiB`/book** (so **50 books ≈ `120 MiB` RAM; 250 books ≈ `600 MiB` RAM** — `<4%` of a `$0/mo` 16 GB HF Docker Space!).
- **Live Offer Volume:** **`160,793` live offers** across **28 books** (`1,633` shared events, `7,823` married offers, `889` canonical market families, **`33,403` live offers with real `$` liquidity limits**, `100%` accounting verified).
- **True Zero-Barrier Per-Book Actors (`--daemon`):** Every book runs its own independent zero-sleep async actor pushing changed deltas over a `tokio::sync::mpsc` channel. Fast books (`BetOnline ~495ms`, `BetOpenly ~725ms`, `Kalshi ~740ms`, `Smarkets ~3.1s`, `Bovada ~4.4s`, `FanDuel ~5.3s`) NEVER wait on slower books.
- **Shared-Oddsmaker Engine Multiplier:** 1 single `kambi.rs` module powers **18 live books** simultaneously with built-in `OC-W6-3` masked-HTTP-200 geo-block detection and polite CDN concurrency gating.
- **Rosetta v2 Canonical Laws (`src/rosetta.rs`):**
  - Zero silent drops (`accounting_100pct_verified == true` invariant on every run).
  - Exact discrete integer equivalence: `Over 3.5` ≡ `4+` (`GE:4:no_push`), `Under 3.5` ≡ `3 or fewer` (`LE:3:no_push`), while whole-number `Over 4.0` (`GT:4:push`) stays strictly separate.
  - Strict DFS Isolation (`underdog.rs`): tagged `settlement_rule = "dfs_multiplier_no_devig"` so DFS pick'em legs NEVER contaminate 2-way sportsbook de-vig math.
  - Sharp **Limit-Raise + Odds-Shorten Steam Detection** (`limit_raised_odds_shortened` when `limit >= $500 && >= 1.5x` while odds shorten — `11` live signals captured in 23s soak).
- **Delta-Only Compressed Storage (`src/delta.rs`):** **`5.43 GB/month` projected across 50 zero-sleep books** (`$0/mo` HF Datasets Parquet or `~$0.08/mo` Cloudflare R2).

## Live Engines Wired (11 Shared Rust Engines → 28 Live Books)
1. `bovada.rs` — Bovada (12 leagues, full game lines + alt lines + `9,454` player props, `26,534` live offers)
2. `matchbook.rs` — Matchbook Exchange (100% parallel-paginated ALL 21 sports + `19,381` live `$USD` liquidity limits)
3. `polymarket.rs` — Polymarket Gamma (`13,120` offers / `12,626` live liquidity limits)
4. `underdog.rs` — Underdog Fantasy DFS (`12,585` isolated `dfs_multiplier_no_devig` prop legs, `3,526` discrete equiv)
5. `fanduel.rs` — FanDuel (ALL 14 sports Tier-0 + dynamic `layout.tabs` Tier-1 deep props, `10,922` offers)
6. `kalshi.rs` — Kalshi Exchange (Sports + `N+` player props + `KXHIGH*` daily weather, `1,320` offers in `740ms`)
7. `prophetx.rs` — ProphetX Public Exchange (uncached `<5s` + `623` live `$USD` liquidity limits)
8. `smarkets.rs` — Smarkets Exchange (live `/v3/markets/{ids}/quotes/` orderbook + `574` live liquidity limits in `3.1s`)
9. `betopenly.rs` — BetOpenly P2P Exchange (`202` offers / `199` live `$USD` limits in `725ms`)
10. `betonline.rs` — BetOnline Sharp Offshore (`142` offers in `495ms`)
11. `kambi.rs` — Shared Kambi Engine (**18 live books:** `ballybet`, `svenskaspel`, `betparx_md`, `betparx_pa`, `betrivers_pa/il/nj/mi/on/ny`, `betuk`, `grosvenor`, `paf`, `unibet_dk/uk/se`, `atg`, `pmu`)

## Modes
- `abet-scraper-fleet --once` — Single concurrent proof across all 28 books + writes self-contained `RUST_FLEET_PROOF.html` & `rust_proof_summary.json`.
- `abet-scraper-fleet --soak 15` — 15-second zero-sleep back-to-back resource & delta-rate benchmark (auto-exits cleanly).
- `abet-scraper-fleet --daemon` — Cloud 24/7 zero-barrier actor fleet + `/health` JSON endpoint on `0.0.0.0:$ABET_PROOF_PORT` (default `7860`) + optional gzip Hub push when `HUB_PUSH_URL` (+ `HUB_PUSH_TOKEN`) are set.
