# `abet-scraper-fleet` — Cloud-Native Pure-Rust Zero-Sleep Sportsbook & Exchange Fleet

Institutional-grade, zero-sleep, modular **Linux Rust (`tokio` + HTTP/2 keep-alive + `rustls` + `rosetta-core`)** odds scraper & cross-book marriage fleet designed to run 24/7 in the cloud (`$0/mo` on HuggingFace Docker Space #2 `2 vCPU / 16 GB RAM`, or any unmetered Linux VPS) pushing gzip-compressed delta-only ticks straight into our 16 GB Rust Hub.

## Measured Live Performance (77 Concurrent Books — 2026-12-16)
- **Live Offer Volume:** **`567,001` live offers** (`76/76` enabled live books green + env-gated FanDuel = **77 books / 18 shared Rust engines**) in **`22.2s` wall time** (**`3,649` shared events**, **`43,928` married offers**, `595+` canonical market families, **6 exchanges with `40,000+` live `$` orderbook liquidity limits**, `100%` accounting verified, `9/9` Rust unit tests PASS, `TOTAL_SECRET_AND_CLIENT_KEY_MATCHES=0`).
- **Peak Memory Footprint:** **`922.6 MiB` peak RSS** holding **567,001 live offers** simultaneously across all 77 books (`< 6%` of a `$0/mo` 16 GB HuggingFace Docker Space!).
- **Exact `CODEX-26/27` Zero-Quarantine Hub Publisher (`src/hub_push.rs`):** Single-venue `X-Bookmaker` envelopes (`{"upserts":[HubOutcome],"withdrawals":[["book_event_id","book_market_id","book_selection_id"]]}`), exact EST/EDT `et_date`, exact Rosetta `duration`/`unit`/`settlement`/`ways`/`tie_rule`, real native `selection_id_raw` across all 18 engines + invalid-sibling guard, strict `local-wal` ACK enforcement, exact `u32` limits + 16-book gzip auto-gate, strict `dfs_multiplier_no_devig` rejection, and env-driven `FANDUEL_PUBLIC_AK` hygiene.
- **Built-In Bloomberg Market, Liquidity & Steam Explorer (`src/explorer_ui.rs` + `src/explorer_server.rs`):** Interactive UI on `GET /` (port `7860`) + `/api/snapshot`, `/api/steam`, `/health` AND self-contained offline `RUST_FLEET_PROOF.html` with search, sport/book/liquidity/DFS/discrete-equiv pills, event drill-down modal, live sharp limit-raise steam tape, and clickable 2D Books × Market Families matrix.
- **Shared-Oddsmaker Engine Multipliers (Per-Host `Semaphore(6)` Paced):** 1 `kambi.rs` powers **35 live books** across `eu-offering-api`, `oc-offering-api` (AU), and `us.offering-api` (CO); 1 `altenar.rs` powers **24 live uncached books (`~300,000+` offers!)**; 1 `openbet_gateway.rs` powers **2 live books**; 1 `openbet_cms.rs` powers **2 UK books**.
- **Delta-Only Compressed Storage (`src/delta.rs`):** **`5.43 GB/month` projected across 50 zero-sleep books** (`$0/mo` HF Datasets Parquet or `~$0.08/mo` Cloudflare R2).

## Live Engines Wired (18 Shared Rust Engines → 77 Live Books)
1. `bovada.rs` — Bovada (`22,242–26,534` live offers / `9,454` props)
2. `matchbook.rs` — Matchbook Exchange (100% parallel-paginated ALL 21 sports + `20,105` live `$USD` liquidity limits)
3. `altenar.rs` — Shared Altenar Engine (**24 live uncached books:** `fastbet`, `everbet`, `nairabet`, `strendus`, `starcasino`, `sevenbet`, `lottoland`, `palms_bet`, `doradobet`, `estrelabet`, `arena_plus`, `team_mexico`, `quickbet`, `campobet`, `dazn_bet`, `sportzino`, `winpot`, `golden_palace`, `allbritish_casino`, `pub_casino`, `merkur_xtip`, `casinobud`, `betsul`, `jokerbet`)
4. `polymarket.rs` — Polymarket Gamma (`13,120` offers / `12,626` live liquidity limits)
5. `underdog.rs` — Underdog Fantasy DFS (`12,585` isolated `dfs_multiplier_no_devig` prop legs)
6. `fanduel.rs` — FanDuel (ALL 14 sports Tier-0 + dynamic `layout.tabs` Tier-1 deep props; env-driven `FANDUEL_PUBLIC_AK`)
7. `prizepicks.rs` — PrizePicks Partner API (`6,930` isolated `dfs_multiplier_no_devig` legs, polite cadence, zero fabricated odds)
8. `openbet_gateway.rs` — Shared OpenBet Gateway v3 (**2 live books:** `livescorebet` `4,675`, `virginbet` `4,675`)
9. `openbet_cms.rs` — Shared Entain CMS (**2 live books:** `coral` `232`, `ladbrokes` `230`)
10. `kalshi.rs` — Kalshi Exchange (Sports + `N+` player props + `KXHIGH*` daily weather, `1,320` offers)
11. `prophetx.rs` — ProphetX Public Exchange (uncached `<5s` + `623` live `$USD` liquidity limits)
12. `smarkets.rs` — Smarkets Exchange (live `/v3/markets/{ids}/quotes/` orderbook + `574` live liquidity limits)
13. `fliff.rs` — Fliff Social Sportsbook (`470` live offers / `94` events, `0` errors)
14. `betr_au.rs` — Betr Australia (`406` live offers / `200` events, `0` errors)
15. `novig.rs` — Novig Official v3 Catalog CLOB (`7,337` offers / `2,186` props / `954` `O3.5≡4+` / `7,081` live `$USD` complement-ask liquidity limits across `181` events, `0` errors)
16. `betopenly.rs` — BetOpenly P2P Exchange (`202` offers / `199` live `$USD` limits)
17. `betonline.rs` — BetOnline Sharp Offshore (`142` offers)
18. `kambi.rs` — Shared Multi-Host Kambi Engine (**35 live books:** `betrivers` 14 jurisdictions [PA/NJ/NY/IL/MI/CO/VA/IN/IA/OH/WV/AZ/MD/ON], `betparx` PA/MD, `ballybet`, `leovegas` 6 jurisdictions [GB/NL/ES/IT/IE/ON], `tabtouch` [AU `oc-offering-api`], `unibet_au` [AU `oc-offering-api`], `rushbet` [CO `us.offering-api`], `betuk`, `grosvenor`, `atg`, `svenskaspel`, `pmu`, `unibet` UK/SE/DK, `paf` + deep props & US futures/outrights)

## Modes
- `abet-scraper-fleet --once` — Single concurrent proof across all 28 books + writes self-contained `RUST_FLEET_PROOF.html` & `rust_proof_summary.json`.
- `abet-scraper-fleet --soak 15` — 15-second zero-sleep back-to-back resource & delta-rate benchmark (auto-exits cleanly).
- `abet-scraper-fleet --daemon` — Cloud 24/7 zero-barrier actor fleet + `/health` JSON endpoint on `0.0.0.0:$ABET_PROOF_PORT` (default `7860`) + optional gzip Hub push when `HUB_PUSH_URL` (+ `HUB_PUSH_TOKEN`) are set.
