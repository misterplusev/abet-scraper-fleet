//! Book Engine (Pure Rust Async HTTP/2): BookMaker (`lines.bookmaker.eu`).
//!
//! Parses BookMaker's public server-rendered `<tbody ... data-game-row data-live="..." data-starts="...">`
//! odds boards directly (zero auth, zero WAF, zero external HTML parser crates).
//! Emits clean `[\w.-]+` deterministic IDs compatible with Hub Rosetta + Live Odds `nativeTriple`.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::Utc;
use futures::stream::{self, StreamExt};
use reqwest::Client;

use crate::engines::{note_fetch_error, BookCycleResult, BookTelemetry};
use crate::rosetta::{
    canonical_event_key, norm_sport, norm_team, parse_discrete_predicate, CanonicalOffer,
};

const BOOKMAKER_SPORTS: &[(&str, &str)] = &[
    ("https://lines.bookmaker.eu/en/sports/football/", "football"),
    ("https://lines.bookmaker.eu/en/sports/basketball/", "basketball"),
    ("https://lines.bookmaker.eu/en/sports/hockey/", "hockey"),
    ("https://lines.bookmaker.eu/en/sports/baseball/", "baseball"),
];

fn extract_attr<'a>(tag: &'a str, attr: &str) -> Option<&'a str> {
    let needle = format!("{attr}=\"");
    let start = tag.find(&needle)? + needle.len();
    let end = tag[start..].find('"')?;
    Some(&tag[start..start + end])
}

fn extract_between<'a>(hay: &'a str, start_pat: &str, end_pat: &str) -> Option<&'a str> {
    let i = hay.find(start_pat)? + start_pat.len();
    let j = hay[i..].find(end_pat)?;
    Some(&hay[i..i + j])
}

fn parse_american_str(raw: &str) -> Option<(i32, f64)> {
    let s = raw
        .trim()
        .replace('\u{2212}', "-")
        .replace("EV", "+100")
        .replace("EVEN", "+100")
        .replace("ev", "+100");
    let am: i32 = s.parse().ok()?;
    if am.abs() < 100 || am.abs() > 100_000 {
        return None;
    }
    let dec = if am > 0 {
        1.0 + (am as f64) / 100.0
    } else {
        1.0 + 100.0 / (am.abs() as f64)
    };
    Some((am, (dec * 10000.0).round() / 10000.0))
}

fn parse_line_num(raw: &str) -> Option<f64> {
    let mut s = raw
        .trim()
        .replace('\u{2212}', "-")
        .replace('½', ".5")
        .replace("PK", "0")
        .replace("pk", "0");
    if s.starts_with("O ") || s.starts_with("U ") || s.starts_with("o ") || s.starts_with("u ") {
        s = s[2..].trim().to_string();
    }
    // Handle "-.5" or "+.5"
    if s.starts_with("-.5") {
        s = "-0.5".to_string();
    } else if s.starts_with("+.5") {
        s = "+0.5".to_string();
    } else if s == ".5" {
        s = "0.5".to_string();
    }
    s.parse::<f64>().ok().filter(|v| v.is_finite())
}

fn slug_to_league(href: &str, default_sport: &str) -> String {
    // e.g. /en/sports/football/nfl/san-francisco-49ers-vs-los-angeles-chargers/
    let parts: Vec<&str> = href.split('/').filter(|s| !s.is_empty()).collect();
    let lg_raw = parts.get(3).copied().unwrap_or(default_sport).to_ascii_lowercase();
    match lg_raw.as_str() {
        "nfl" => "NFL".to_string(),
        "college-football" | "ncaaf" | "cfb" => "CFB".to_string(),
        "nba" => "NBA".to_string(),
        "college-basketball" | "ncaab" | "cbb" => "NCAAB".to_string(),
        "nhl" => "NHL".to_string(),
        "mlb" => "MLB".to_string(),
        other => other.to_ascii_uppercase(),
    }
}

fn sanitize_id(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect::<String>()
        .trim_matches('_')
        .chars()
        .take(96)
        .collect()
}

/// Parses BookMaker's `<tbody ... data-game-row ...>` HTML blocks into CanonicalOffers.
pub fn parse_bookmaker_html(html: &str, default_sport: &str, observed_ms: i64) -> Vec<CanonicalOffer> {
    let sp = norm_sport(default_sport);
    let mut offers = Vec::new();
    let mut pos = 0usize;

    while let Some(rel) = html[pos..].find("<tbody") {
        let tb_start = pos + rel;
        let Some(tb_end_rel) = html[tb_start..].find("</tbody>") else {
            break;
        };
        let block = &html[tb_start..tb_start + tb_end_rel];
        pos = tb_start + tb_end_rel + 8;

        let Some(tag_close) = block.find('>') else { continue };
        let open_tag = &block[..tag_close];
        if !open_tag.contains("data-game-row") {
            continue;
        }

        let start_iso = extract_attr(open_tag, "data-starts").unwrap_or("").to_string();
        let is_live = extract_attr(open_tag, "data-live").unwrap_or("0") == "1";

        // Extract the two desktop rows with `<th scope="row" class="bm-team">`
        let mut team_rows: Vec<(String, String, Vec<(String, String)>)> = Vec::new();
        let mut rpos = 0usize;
        while let Some(trel) = block[rpos..].find("<th scope=\"row\" class=\"bm-team\">") {
            let tstart = rpos + trel;
            let rend = block[tstart..].find("</tr>").map(|x| tstart + x).unwrap_or(block.len());
            let row_slice = &block[tstart..rend];
            rpos = rend;

            let href = extract_attr(row_slice, "href").unwrap_or("").to_string();
            let team_name = extract_between(row_slice, "<span>", "</span>")
                .unwrap_or("")
                .trim()
                .replace("&amp;", "&");
            if team_name.is_empty() {
                continue;
            }

            // Extract up to 3 `<td class="bm-c">` chips (Spread, Total, Moneyline)
            let mut cols: Vec<(String, String)> = Vec::new();
            let mut cpos = 0usize;
            while let Some(crel) = row_slice[cpos..].find("<td class=\"bm-c\">") {
                let cstart = cpos + crel;
                let cend = row_slice[cstart..].find("</td>").map(|x| cstart + x).unwrap_or(row_slice.len());
                let cell = &row_slice[cstart..cend];
                cpos = cend;
                let b_txt = extract_between(cell, "<b>", "</b>").unwrap_or("").trim().to_string();
                let sm_txt = extract_between(cell, "<small>", "</small>").unwrap_or("").trim().to_string();
                cols.push((b_txt, sm_txt));
            }
            team_rows.push((href, team_name, cols));
        }

        if team_rows.len() < 2 {
            continue;
        }
        let (href0, away, cols_away) = &team_rows[0];
        let (_href1, home, cols_home) = &team_rows[1];
        if away.is_empty() || home.is_empty() {
            continue;
        }

        let league = slug_to_league(href0, default_sport);
        let slug_part = href0
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("event");
        let date_part = start_iso.get(..10).unwrap_or("nodate").replace('-', "");
        let ev_id = sanitize_id(&format!("bm_{slug_part}_{date_part}"));
        let ev_name = format!("{away} @ {home}");
        let ev_key = canonical_event_key(&sp, away, home, &start_iso);

        for (idx, (team, cols)) in [(away, cols_away), (home, cols_home)].into_iter().enumerate() {
            let side_tag = if idx == 0 { "away" } else { "home" };

            // Col 0: Spread (`<b>-10½</b><small>-105</small>`)
            if let Some((line_txt, odds_txt)) = cols.first() {
                if let (Some(hcp), Some((am, dec))) = (parse_line_num(line_txt), parse_american_str(odds_txt)) {
                    let (pred, eq) = parse_discrete_predicate("spread", team, Some(hcp));
                    let pt_slug = format!("{:.1}", hcp).replace('+', "p").replace('-', "m");
                    offers.push(CanonicalOffer {
                        book: "bookmaker".to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live,
                        market_id_raw: format!("{ev_id}_spread"),
                        raw_market_type: "Spread".to_string(),
                        raw_market_name: "Spread".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "spread".to_string(),
                        period: "full_game".to_string(),
                        subject: norm_team(team),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_raw: format!("{team} {hcp:+}"),
                        selection_id_raw: format!("{ev_id}_spread_{side_tag}_{pt_slug}"),
                        handicap: Some(hcp),
                        price_decimal: dec,
                        price_american: Some(am),
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }

            // Col 1: Total (`<b>O 50½</b><small>-112</small>` / `<b>U 50½</b><small>-108</small>`)
            if let Some((line_txt, odds_txt)) = cols.get(1) {
                if let (Some(pt), Some((am, dec))) = (parse_line_num(line_txt), parse_american_str(odds_txt)) {
                    let side_lbl = if line_txt.trim_start().starts_with('U') || idx == 1 {
                        "Under"
                    } else {
                        "Over"
                    };
                    let (pred, eq) = parse_discrete_predicate("total", side_lbl, Some(pt.abs()));
                    offers.push(CanonicalOffer {
                        book: "bookmaker".to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live,
                        market_id_raw: format!("{ev_id}_total"),
                        raw_market_type: "Total".to_string(),
                        raw_market_name: "Total".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "total".to_string(),
                        period: "full_game".to_string(),
                        subject: "game".to_string(),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_raw: format!("{side_lbl} {}", pt.abs()),
                        selection_id_raw: format!("{ev_id}_total_{}_{:.1}", side_lbl.to_ascii_lowercase(), pt.abs()),
                        handicap: Some(pt.abs()),
                        price_decimal: dec,
                        price_american: Some(am),
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }

            // Col 2: Moneyline (`<b>-609</b>`)
            if let Some((ml_txt, _)) = cols.get(2) {
                if let Some((am, dec)) = parse_american_str(ml_txt) {
                    let (pred, eq) = parse_discrete_predicate("moneyline", team, None);
                    offers.push(CanonicalOffer {
                        book: "bookmaker".to_string(),
                        sport: sp.clone(),
                        league: league.clone(),
                        event_id_raw: ev_id.clone(),
                        event_name: ev_name.clone(),
                        away_team: away.clone(),
                        home_team: home.clone(),
                        start_time_utc: start_iso.clone(),
                        is_live,
                        market_id_raw: format!("{ev_id}_ml"),
                        raw_market_type: "Moneyline".to_string(),
                        raw_market_name: "Moneyline".to_string(),
                        canonical_event_key: ev_key.clone(),
                        canonical_market_family: "moneyline".to_string(),
                        period: "full_game".to_string(),
                        subject: norm_team(team),
                        canonical_predicate: pred,
                        equiv_mode: eq,
                        settlement_rule: "incl_ot".to_string(),
                        selection_raw: team.clone(),
                        selection_id_raw: format!("{ev_id}_ml_{side_tag}"),
                        handicap: None,
                        price_decimal: dec,
                        price_american: Some(am),
                        limit_usd: None,
                        observed_at_ms: observed_ms,
                    });
                }
            }
        }
    }
    offers
}

pub async fn scrape_bookmaker(client: &Client) -> BookCycleResult {
    let t0 = Instant::now();
    let observed_ms = Utc::now().timestamp_millis();

    let targets: Vec<(String, String)> = BOOKMAKER_SPORTS
        .iter()
        .map(|(u, s)| ((*u).to_string(), (*s).to_string()))
        .collect();

    let results: Vec<_> = stream::iter(targets)
        .map(|(url, sp)| {
            let client = client.clone();
            async move {
                let resp = client
                    .get(&url)
                    .header("Accept", "text/html,application/xhtml+xml")
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(format!("HTTP {}", resp.status()).into());
                }
                let bs = resp.bytes().await?;
                let len = bs.len();
                let html = String::from_utf8_lossy(&bs);
                let offs = parse_bookmaker_html(&html, &sp, observed_ms);
                Ok((sp, offs, len))
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut all_offers: HashMap<String, CanonicalOffer> = HashMap::new();
    let mut raw_bytes = 0usize;
    let mut http_reqs = 0usize;
    let mut errors = 0usize;
    let mut active_sports: HashSet<String> = HashSet::new();

    for r in results {
        match r {
            Ok((sp, offs, rb)) => {
                http_reqs += 1;
                raw_bytes += rb;
                if !offs.is_empty() {
                    active_sports.insert(sp);
                }
                for o in offs {
                    all_offers.insert(format!("{}:{}", o.market_id_raw, o.selection_id_raw), o);
                }
            }
            Err(e) => {
                errors += 1;
                note_fetch_error("bookmaker", &*e);
            }
        }
    }

    let offers: Vec<CanonicalOffer> = all_offers.into_values().collect();
    let leagues: HashSet<&str> = offers.iter().map(|o| o.league.as_str()).collect();
    let events: HashSet<&str> = offers.iter().map(|o| o.event_id_raw.as_str()).collect();
    let fams: HashSet<&str> = offers.iter().map(|o| o.canonical_market_family.as_str()).collect();
    let cycle_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 10.0).round() / 10.0;

    BookCycleResult {
        telemetry: BookTelemetry {
            book: "bookmaker".to_string(),
            engine: "bookmaker".to_string(),
            cycle_ms,
            tier0_ms: cycle_ms,
            http_requests: http_reqs,
            raw_kb: ((raw_bytes as f64 / 1024.0) * 10.0).round() / 10.0,
            sports_active: active_sports.len(),
            leagues_count: leagues.len(),
            upstream_total_events: None,
            captured_events: events.len(),
            completeness_pct: if events.is_empty() { 0.0 } else { 100.0 },
            total_offers: offers.len(),
            prop_offers: 0,
            discrete_equiv_offers: 0,
            offers_with_limit_usd: 0,
            market_families_count: fams.len(),
            errors_count: errors,
            masked_geo_blocked: false,
        },
        offers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bookmaker_html_parser() {
        let html = r#"
        <tbody class="row" data-game-row data-live="0" data-starts="2026-12-18T01:15:00Z">
        <tr><th scope="row" class="bm-team"><a href="/en/sports/football/nfl/san-francisco-49ers-vs-los-angeles-chargers/"><span>San Francisco 49ers</span></a></th>
            <td class="bm-c"><span class="bm-chip"><b>-10½</b><small>-105</small></span></td>
            <td class="bm-c"><span class="bm-chip"><b>O 50½</b><small>-112</small></span></td>
            <td class="bm-c"><span class="bm-chip"><b>-609</b></span></td></tr>
        <tr><th scope="row" class="bm-team"><a href="/en/sports/football/nfl/san-francisco-49ers-vs-los-angeles-chargers/"><span>Los Angeles Chargers</span></a></th>
            <td class="bm-c"><span class="bm-chip"><b>+10½</b><small>-115</small></span></td>
            <td class="bm-c"><span class="bm-chip"><b>U 50½</b><small>-108</small></span></td>
            <td class="bm-c"><span class="bm-chip"><b>+452</b></span></td></tr>
        </tbody>"#;
        let offs = parse_bookmaker_html(html, "football", 1797500000000);
        assert_eq!(offs.len(), 6);
        assert_eq!(offs[0].book, "bookmaker");
        assert_eq!(offs[0].league, "NFL");
        assert!(offs.iter().any(|o| o.canonical_market_family == "moneyline" && o.price_american == Some(-609)));
        assert!(offs.iter().any(|o| o.canonical_market_family == "spread" && o.handicap == Some(-10.5)));
        assert!(offs.iter().any(|o| o.canonical_market_family == "total" && o.handicap == Some(50.5)));
    }
}
