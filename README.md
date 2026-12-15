# `abet-scraper-fleet` — Cloud-Native Pure-Rust Zero-Sleep Sportsbook & Exchange Fleet

Institutional-grade, zero-sleep, modular **Linux Rust (`tokio` + HTTP/2 keep-alive + `rustls` + `rosetta-core`)** odds scraper & cross-book marriage fleet designed to run 24/7 in the cloud (`$0/mo` on HuggingFace Docker Space #2 `2 vCPU / 16 GB RAM`, or any unmetered Linux VPS) pushing gzip-compressed delta-only ticks straight into our 16 GB Rust Hub.

## Why Pure Rust Over Python
- **16.6× less RAM per book:** `~4.0 MiB`/book zero-sleep (`51.6 MiB` total for 13 concurrent books) vs `65.8 MiB`/book in Python → **50 books = `~200 MiB` RAM; 250 books = `~1.0 GB` RAM**.
- **True Zero-Barrier Per-Book Actors (`--daemon`):** Every book runs its own independent zero-sleep async actor pushing changed deltas over a `tokio::sync::mpsc` channel. Fast books (`BetOnline ~250ms`, `BetOpenly ~300ms`, `Kalshi ~565ms`, `FanDuel ~800ms`) NEVER wait on slower books.
- **Shared-Oddsmaker Engine Multiplier:** 1 single `kambi.rs` module powers **8+ live books** simultaneously (`BetRivers PA/NJ/NY`, `BetParx PA`, `Unibet UK/SE/DK`, `Paf`) with built-in `OC-W6-3` masked-HTTP-200 geo-block detection.
- **Rosetta v2 Canonical Laws (`src/rosetta.rs`):**
  - Zero silent drops (`accounting_100pct_verified == true` invariant on every run).
  - Exact discrete integer equivalence: `Over 3.5` ≡ `4+` (`GE:4:no_push`), `Under 3.5` ≡ `3 or fewer` (`LE:3:no_push`), while whole-number `Over 4.0` (`GT:4:push`) stays strictly separate.
  - Sharp **Limit-Raise + Odds-Shorten Steam Detection** (`limit_raised_odds_shortened` when `limit >= $500 && >= 1.5x` while odds shorten).
- **Delta-Only Compressed Storage (`src/delta.rs`):** `~25 GB/month` across **50 zero-sleep books** (`$0/mo` HF Datasets Parquet or `~$0.37/mo` Cloudflare R2).

## Live Engines Wired (8 Shared Rust Engines → 15 Live Books)
1. `fanduel.rs` — FanDuel (ALL 14 sports Tier-0 + dynamic `layout.tabs` Tier-1 deep props)
2. `matchbook.rs` — Matchbook Exchange (100% parallel-paginated ALL 21 sports + live `$USD` liquidity)
3. `prophetx.rs` — ProphetX Public Exchange (uncached `<5s` + live `$USD` liquidity)
4. `betopenly.rs` — BetOpenly P2P Exchange (uncached `<5s` + live `$USD` limits)
5. `kalshi.rs` — Kalshi Exchange (Sports + `N+` player props + `KXHIGH*` daily weather)
6. `polymarket.rs` — Polymarket Gamma (Sports + high-volume prediction markets)
7. `betonline.rs` — BetOnline Sharp Offshore (via verified CF relay + native limits)
8. `kambi.rs` — Shared Kambi Engine (**8 live books:** `BetRivers PA/NJ/NY`, `BetParx PA`, `Unibet UK/SE/DK`, `Paf`)

## Modes
- `abet-scraper-fleet --once` — Single concurrent proof across all 15 books + writes self-contained `RUST_FLEET_PROOF.html` & `rust_proof_summary.json`.
- `abet-scraper-fleet --soak 15` — 15-second zero-sleep back-to-back resource & delta-rate benchmark (auto-exits cleanly).
- `abet-scraper-fleet --daemon` — Cloud 24/7 zero-barrier actor fleet + `/health` JSON endpoint on `0.0.0.0:$ABET_PROOF_PORT` (default `7860`) + optional gzip Hub push when `HUB_PUSH_URL` (+ `HUB_PUSH_TOKEN`) are set.
