# `abet-scraper-fleet` — Cloud-Native Pure-Rust Zero-Sleep Sportsbook & Exchange Fleet

Institutional-grade, zero-sleep, modular **Linux Rust (`tokio` + HTTP/2 keep-alive + `rustls` + `rosetta-core`)** odds scraper & cross-book marriage fleet designed to run 24/7 in the cloud (`$0/mo` on HuggingFace Docker Space #2 `2 vCPU / 16 GB RAM`, or any unmetered Linux VPS) pushing gzip-compressed delta-only ticks straight into our 16 GB Rust Hub.

## Measured Live Performance (39 Concurrent Books — 2026-12-15)
- **Live Offer Volume:** **`222,703` live offers** across **39 books / 18 shared Rust engines** in **`14.8s` wall time** (**`3,237` shared events**, **`29,454` married offers**, `837` canonical market families, **6 exchanges with `40,000+` live `$` orderbook liquidity limits**, `100%` accounting verified, `9/9` Rust unit tests PASS, `TOTAL_SECRET_AND_CLIENT_KEY_MATCHES=0`).
- **Exact `CODEX-26` Zero-Quarantine Hub Publisher (`src/hub_push.rs`):** Single-venue `X-Bookmaker` envelopes (`{"upserts":[HubOutcome],"withdrawals":[["book_event_id","book_market_id","book_selection_id"]]}`), full baseline on sweep #1, delta upserts + complete-sweep tombstones (`errors_count == 0`), durable WAL ACK verification (`HTTP 200` + `X-Abet-Receipt-Storage: local-wal`), bounded retries, strict `dfs_multiplier_no_devig` rejection, optional gzip (`HUB_PUSH_GZIP=1`), `HUB_PUSH_ALLOWLIST` opt-in, and zero hardcoded client keys (`FANDUEL_PUBLIC_AK` env-driven).
- **27× less RAM per book than Python:** **`66.52 MiB` peak RSS across 28 zero-sleep books = `2.38 MiB`/book** (so **50 books ≈ `120 MiB` RAM; 250 books ≈ `600 MiB` RAM** — `<4%` of a `$0/mo` 16 GB HF Docker Space!).
- **Built-In Bloomberg Market, Liquidity & Steam Explorer (`src/explorer_ui.rs` + `src/explorer_server.rs`):** Interactive UI on `GET /` (port `7860`) + `/api/snapshot`, `/api/steam`, `/health` AND self-contained offline `RUST_FLEET_PROOF.html` with search, sport/book/liquidity/DFS/discrete-equiv pills, event drill-down modal, live sharp limit-raise steam tape, and clickable 2D Books × Market Families matrix.
- **Shared-Oddsmaker Engine Multipliers:** 1 `kambi.rs` powers **18 live books**; 1 `altenar.rs` powers **3 live uncached books (`42,967` offers!)**; 1 `openbet_gateway.rs` powers **2 live books (`9,350` offers!)**; 1 `openbet_cms.rs` powers **2 UK books (`462` offers)**.
- **Delta-Only Compressed Storage (`src/delta.rs`):** **`5.43 GB/month` projected across 50 zero-sleep books** (`$0/mo` HF Datasets Parquet or `~$0.08/mo` Cloudflare R2).

## Live Engines Wired (18 Shared Rust Engines → 39 Live Books)
1. `bovada.rs` — Bovada (`26,534` live offers / `9,454` props)
2. `matchbook.rs` — Matchbook Exchange (100% parallel-paginated ALL 21 sports + `19,381` live `$USD` liquidity limits)
3. `altenar.rs` — Shared Altenar Engine (**3 live uncached books:** `nairabet` `16,410`, `doradobet` `14,152`, `winpot` `12,405` = **`42,967` offers**)
4. `polymarket.rs` — Polymarket Gamma (`13,120` offers / `12,626` live liquidity limits)
5. `underdog.rs` — Underdog Fantasy DFS (`12,585` isolated `dfs_multiplier_no_devig` prop legs)
6. `fanduel.rs` — FanDuel (ALL 14 sports Tier-0 + dynamic `layout.tabs` Tier-1 deep props; env-driven `FANDUEL_PUBLIC_AK`)
7. `prizepicks.rs` — PrizePicks Partner API (`6,930` isolated `dfs_multiplier_no_devig` legs, polite cadence, zero fabricated odds)
8. `openbet_gateway.rs` — Shared OpenBet Gateway v3 (**2 live books:** `livescorebet` `4,675`, `virginbet` `4,675` = **`9,350` offers**)
9. `openbet_cms.rs` — Shared Entain CMS (**2 live books:** `coral` `232`, `ladbrokes` `230`)
10. `kalshi.rs` — Kalshi Exchange (Sports + `N+` player props + `KXHIGH*` daily weather, `1,320` offers in `740ms`)
11. `prophetx.rs` — ProphetX Public Exchange (uncached `<5s` + `623` live `$USD` liquidity limits)
12. `smarkets.rs` — Smarkets Exchange (live `/v3/markets/{ids}/quotes/` orderbook + `574` live liquidity limits)
13. `fliff.rs` — Fliff Social Sportsbook (`470` live offers / `94` events in `1.16s`, `0` errors)
14. `betr_au.rs` — Betr Australia (`406` live offers / `200` events in `1.16s`, `0` errors)
15. `novig.rs` — Novig Official v3 Catalog CLOB (`7,337` offers / `2,186` props / `954` `O3.5≡4+` / `7,081` live `$USD` complement-ask liquidity limits across `181` events in `7.5s`, `0` errors)
16. `betopenly.rs` — BetOpenly P2P Exchange (`202` offers / `199` live `$USD` limits)
17. `betonline.rs` — BetOnline Sharp Offshore (`142` offers)
18. `kambi.rs` — Shared Kambi Engine (**18 live books:** `ballybet`, `svenskaspel`, `betparx_md`, `betparx_pa`, `betrivers_pa/il/nj/mi/on/ny`, `betuk`, `grosvenor`, `paf`, `unibet_dk/uk/se`, `atg`, `pmu`)

## Modes
- `abet-scraper-fleet --once` — Single concurrent proof across all 28 books + writes self-contained `RUST_FLEET_PROOF.html` & `rust_proof_summary.json`.
- `abet-scraper-fleet --soak 15` — 15-second zero-sleep back-to-back resource & delta-rate benchmark (auto-exits cleanly).
- `abet-scraper-fleet --daemon` — Cloud 24/7 zero-barrier actor fleet + `/health` JSON endpoint on `0.0.0.0:$ABET_PROOF_PORT` (default `7860`) + optional gzip Hub push when `HUB_PUSH_URL` (+ `HUB_PUSH_TOKEN`) are set.
