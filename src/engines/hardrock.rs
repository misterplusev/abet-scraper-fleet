//! Dedicated Per-Book Rust Scraper Module: Hard Rock Bet (`hardrock.rs`).
//!
//! Uses Pure-Rust `reqwest + rustls` via our sanctioned `$0.00/mo` 9-key `abet-theoddsapi-proxy`
//! shared batch cache (zero OpenSSL 3 TLS errors, strict daily credit cap).

use reqwest::Client;

use crate::engines::theoddsapi_shared::{parse_oddsapi_sport_for_book, scrape_us_regulated_book};
use crate::engines::BookCycleResult;

pub async fn scrape_hardrock(client: &Client) -> BookCycleResult {
    scrape_us_regulated_book(client, "hardrock", "hardrock_us_proxy").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_hardrock_parser_extracts_totals() {
        let events = vec![json!({
            "id": "hr_ev_1",
            "away_team": "Boston Celtics",
            "home_team": "Los Angeles Lakers",
            "commence_time": "2026-12-18T03:00:00Z",
            "bookmakers": [{
                "key": "hardrockbet",
                "markets": [{"key": "totals", "outcomes": [{"name": "Over", "price": 1.91, "point": 228.5}, {"name": "Under", "price": 1.91, "point": 228.5}]}]
            }]
        })];
        let offers = parse_oddsapi_sport_for_book(&events, "hardrockbet", "hardrock", "basketball", "NBA", 1797500000000);
        assert_eq!(offers.len(), 2);
        assert!(offers.iter().all(|o| o.book == "hardrock" && o.handicap == Some(228.5)));
    }
}
