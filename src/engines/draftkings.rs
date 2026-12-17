//! Dedicated Per-Book Rust Scraper Module: DraftKings (`draftkings.rs`).
//!
//! Uses Pure-Rust `reqwest + rustls` via our sanctioned `$0.00/mo` 9-key `abet-theoddsapi-proxy`
//! shared batch cache (zero OpenSSL 3 TLS errors, strict daily credit cap).

use reqwest::Client;

use crate::engines::theoddsapi_shared::{parse_oddsapi_sport_for_book, scrape_us_regulated_book};
use crate::engines::BookCycleResult;

pub async fn scrape_draftkings(client: &Client) -> BookCycleResult {
    scrape_us_regulated_book(client, "draftkings", "draftkings_us_proxy").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_draftkings_parser_extracts_ml_spread_total() {
        let events = vec![json!({
            "id": "dk_ev_1",
            "away_team": "San Francisco 49ers",
            "home_team": "Los Angeles Chargers",
            "commence_time": "2026-12-18T01:15:00Z",
            "bookmakers": [{
                "key": "draftkings",
                "markets": [
                    {"key": "h2h", "outcomes": [{"name": "San Francisco 49ers", "price": 1.16}, {"name": "Los Angeles Chargers", "price": 5.60}]},
                    {"key": "spreads", "outcomes": [{"name": "San Francisco 49ers", "price": 1.91, "point": -10.5}, {"name": "Los Angeles Chargers", "price": 1.91, "point": 10.5}]},
                    {"key": "totals", "outcomes": [{"name": "Over", "price": 1.91, "point": 47.5}, {"name": "Under", "price": 1.91, "point": 47.5}]}
                ]
            }]
        })];
        let offers = parse_oddsapi_sport_for_book(&events, "draftkings", "draftkings", "football", "NFL", 1797500000000);
        assert_eq!(offers.len(), 6);
        assert!(offers.iter().all(|o| o.book == "draftkings" && o.league == "NFL"));
    }
}
