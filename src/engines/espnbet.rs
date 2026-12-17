//! Dedicated Per-Book Rust Scraper Module: ESPN BET (`espnbet.rs`).
//!
//! Uses Pure-Rust `reqwest + rustls` via our sanctioned `$0.00/mo` 9-key `abet-theoddsapi-proxy`
//! shared batch cache (zero OpenSSL 3 TLS errors, strict daily credit cap).

use reqwest::Client;

use crate::engines::theoddsapi_shared::{parse_oddsapi_sport_for_book, scrape_us_regulated_book};
use crate::engines::BookCycleResult;

pub async fn scrape_espnbet(client: &Client) -> BookCycleResult {
    scrape_us_regulated_book(client, "espnbet", "espnbet_us_proxy").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_espnbet_parser_extracts_spread() {
        let events = vec![json!({
            "id": "espn_ev_1",
            "away_team": "Chicago Bears",
            "home_team": "Buffalo Bills",
            "commence_time": "2026-12-20T18:00:00Z",
            "bookmakers": [{
                "key": "espnbet",
                "markets": [{"key": "spreads", "outcomes": [{"name": "Chicago Bears", "price": 1.91, "point": 7.5}, {"name": "Buffalo Bills", "price": 1.91, "point": -7.5}]}]
            }]
        })];
        let offers = parse_oddsapi_sport_for_book(&events, "espnbet", "espnbet", "football", "NFL", 1797500000000);
        assert_eq!(offers.len(), 2);
        assert!(offers.iter().all(|o| o.book == "espnbet"));
    }
}
