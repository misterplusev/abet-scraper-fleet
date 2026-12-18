//! Book #2 Modular Async HTTP/2 Rust Engine: Matchbook Exchange (100% Paginated ALL 21 Sports + Live $ Limits).

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;

use crate::engines::{note_error, note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, classify_market_family, decimal_to_american, json_id_str, norm_sport,
    norm_team, norm_text, parse_discrete_predicate, split_matchup, CanonicalOffer,
};

const MB_BASE: &str = "https://api.matchbook.com/edge/rest";

fn parse_events(events: &[Value], sport_name: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let sp = norm_sport(sport_name);
    let mut offers = Vec::new();

    for ev in events {
        let ev_id = json_id_str(ev.get("id"));
        let ev_name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
        let (away, home) = split_matchup(&ev_name);
        let start_iso = ev.get("start").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let is_live = ev.get("in-running-flag").and_then(|v| v.as_bool()).unwrap_or(false);

        let mut league = sport_name.to_string();
        if let Some(tags) = ev.get("meta-tags").and_then(|v| v.as_array()) {
            for tag in tags {
                let t = tag.get("type").and_then(|v| v.as_str()).unwrap_or("");
                if t.eq_ignore_ascii_case("COMPETITION") || t.eq_ignore_ascii_case("LEAGUE") {
                    if let Some(nm) = tag.get("name").and_then(|v| v.as_str()) {
                        league = nm.to_string();
                        break;
                    }
                }
            }
        }

        let ev_key = canonical_event_key(&sp, &away, &home, &start_iso);
        let Some(markets) = ev.get("markets").and_then(|v| v.as_array()) else {
            continue;
        };

        for m in markets {
            if !m.get("status").and_then(|v| v.as_str()).unwrap_or("open").eq_ignore_ascii_case("open") {
                continue;
            }
            let mid = json_id_str(m.get("id"));
            let raw_mtype = m.get("market-type").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let raw_mname = m.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let (fam, period) = classify_market_family(&raw_mtype, &raw_mname);
            let stat_name = fam.strip_prefix("prop_").unwrap_or(&fam);

            let rule = if fam == "moneyline_3way" {
                "3way_reg"
            } else if sp == "soccer" && matches!(fam.as_str(), "moneyline" | "spread" | "total") {
                "reg_90m"
            } else {
                "incl_ot"
            }
            .to_string();

            let m_hcp = m.get("handicap").and_then(|v| v.as_f64());
            let Some(runners) = m.get("runners").and_then(|v| v.as_array()) else {
                continue;
            };

            for r in runners {
                if !r.get("status").and_then(|v| v.as_str()).unwrap_or("open").eq_ignore_ascii_case("open") {
                    continue;
                }
                let Some(prices) = r.get("prices").and_then(|v| v.as_array()) else {
                    continue;
                };
                let mut best_dec = 0.0f64;
                let mut best_avail: Option<f64> = None;
                for p in prices {
                    if p.get("side").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("back") {
                        let d = p.get("decimal-odds").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        if d > best_dec {
                            best_dec = d;
                            best_avail = p.get("available-amount").and_then(|v| v.as_f64()).map(|x| (x * 100.0).round() / 100.0);
                        }
                    }
                }
                if best_dec <= 1.0001 {
                    continue;
                }

                let sel_raw = r.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                let mut hcp = r.get("handicap").and_then(|v| v.as_f64()).or(m_hcp);
                if hcp == Some(0.0) && matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "btts" | "outright_future") {
                    hcp = None;
                }

                let subject = if matches!(fam.as_str(), "total" | "alt_total") {
                    "game".to_string()
                } else if matches!(fam.as_str(), "moneyline" | "moneyline_3way" | "spread" | "alt_spread") {
                    norm_team(&sel_raw)
                } else {
                    let n = norm_text(&sel_raw);
                    if n.is_empty() { "game".to_string() } else { n }
                };

                let (pred, eq_mode) = parse_discrete_predicate(stat_name, &sel_raw, hcp);

                offers.push(CanonicalOffer {
                    book: "matchbook".to_string(),
                    sport: sp.clone(),
                    league: league.clone(),
                    event_id_raw: ev_id.clone(),
                    event_name: ev_name.clone(),
                    away_team: away.clone(),
                    home_team: home.clone(),
                    start_time_utc: start_iso.clone(),
                    is_live,
                    market_id_raw: mid.clone(),
                    raw_market_type: raw_mtype.clone(),
                    raw_market_name: raw_mname.clone(),
                    canonical_event_key: ev_key.clone(),
                    canonical_market_family: fam.clone(),
                    period: period.clone(),
                    subject,
                    canonical_predicate: pred,
                    equiv_mode: eq_mode,
                    settlement_rule: rule.clone(),
                    selection_id_raw: json_id_str(r.get("id")),
                    selection_raw: sel_raw,
                    handicap: hcp,
                    price_decimal: (best_dec * 10000.0).round() / 10000.0,
                    price_american: decimal_to_american(best_dec),
                    limit_usd: best_avail,
                    observed_at_ms: observed_ms,
                });
            }
        }
    }
    offers
}

pub async fn scrape_matchbook(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let mut sports: Vec<(i64, String)> = Vec::new();
    let mut seen_sids: HashSet<i64> = HashSet::new();
    let mut raw_bytes: usize = 0;
    let mut http_reqs: usize = 0;
    let mut errors: usize = 0;

    let nav = client.get(format!("{MB_BASE}/navigation")).send().await.and_then(|r| r.error_for_status());
    if let Err(e) = &nav {
        errors += 1;
        note_fetch_error("matchbook", e);
    }
    if let Ok(resp) = nav {
        http_reqs += 1;
        if let Ok(bs) = resp.bytes().await {
            raw_bytes += bs.len();
            if let Ok(Value::Array(nodes)) = serde_json::from_slice::<Value>(&bs) {
                for node in nodes {
                    if let Some(tags) = node.get("meta-tags").and_then(|v| v.as_array()) {
                        for tag in tags {
                            if tag.get("type").and_then(|v| v.as_str()).unwrap_or("").eq_ignore_ascii_case("SPORT") {
                                if let Some(sid) = tag.get("id").and_then(|v| v.as_i64()) {
                                    let nm = tag.get("name").or_else(|| tag.get("url-name")).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    if !nm.is_empty() && seen_sids.insert(sid) {
                                        sports.push((sid, nm));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let sport_results: Vec<_> = stream::iter(sports)
        .map(|(sid, sname)| {
            let client = client.clone();
            async move {
                let per_page = 100usize;
                let url0 = format!(
                    "{MB_BASE}/events?sport-ids={sid}&per-page={per_page}&offset=0&states=open&exchange-type=back-lay&odds-type=DECIMAL&currency=USD&include-event-participants=true"
                );
                let resp0 = client.get(&url0).send().await?.error_for_status()?;
                let bs0 = resp0.bytes().await?;
                let mut rb = bs0.len();
                let mut reqs = 1usize;
                let mut failed_pages = 0usize;
                let val0: Value = serde_json::from_slice(&bs0)?;
                let up_total = val0.get("total").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                let mut evs_all = val0.get("events").and_then(|v| v.as_array()).cloned().unwrap_or_default();

                // Parallel page fan-out for ALL remaining pages (zero sequential waterfall!)
                if up_total > evs_all.len() && evs_all.len() >= per_page {
                    let offsets: Vec<usize> = (per_page..up_total).step_by(per_page).collect();
                    let extra: Vec<_> = stream::iter(offsets)
                        .map(|off| {
                            let client = client.clone();
                            async move {
                                let url = format!(
                                    "{MB_BASE}/events?sport-ids={sid}&per-page={per_page}&offset={off}&states=open&exchange-type=back-lay&odds-type=DECIMAL&currency=USD&include-event-participants=true"
                                );
                                let r = client.get(&url).send().await.ok()?.error_for_status().ok()?;
                                let bs = r.bytes().await.ok()?;
                                let len = bs.len();
                                let v: Value = serde_json::from_slice(&bs).ok()?;
                                let batch = v.get("events").and_then(|x| x.as_array()).cloned().unwrap_or_default();
                                Some((len, batch))
                            }
                        })
                        .buffer_unordered(8)
                        .collect()
                        .await;
                    for item in extra {
                        reqs += 1;
                        // A missing page must count: otherwise the sweep looks complete and its prices get withdrawn.
                        let Some(item) = item else {
                            failed_pages += 1;
                            continue;
                        };
                        rb += item.0;
                        evs_all.extend(item.1);
                    }
                }

                let offs = parse_events(&evs_all, &sname, observed_ms);
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((sname, up_total, evs_all.len(), offs, rb, reqs, failed_pages))
            }
        })
        .buffer_unordered(24)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut up_events_sum = 0usize;
    let mut cap_events_sum = 0usize;
    let mut active_sports = 0usize;

    for r in sport_results {
        match r {
            Ok((sname, up_tot, cap_tot, offs, rb, reqs, failed_pages)) => {
                if failed_pages > 0 {
                    errors += failed_pages;
                    note_error("matchbook", &format!("{sname}: {failed_pages} result pages failed"));
                }
                http_reqs += reqs;
                raw_bytes += rb;
                up_events_sum += up_tot;
                cap_events_sum += cap_tot;
                if !offs.is_empty() {
                    active_sports += 1;
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}:{:?}", o.market_id_raw, o.selection_raw, o.handicap), o);
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("matchbook", &*e);
            }
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let limits_cnt = offers.iter().filter(|o| o.limit_usd.is_some()).count();
    let comp_pct = if up_events_sum > 0 {
        ((cap_events_sum as f64 / up_events_sum as f64) * 10000.0).round() / 100.0
    } else {
        100.0
    };
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "matchbook".to_string(),
            engine: "matchbook_clob".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports,
            leagues_count: leagues.len(),
            upstream_total_events: Some(up_events_sum),
            captured_events: cap_events_sum,
            completeness_pct: comp_pct,
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: limits_cnt,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}
