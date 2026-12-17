//! Dedicated Per-Book Rust Scraper Module: BetMGM (`betmgm.rs`).
//!
//! Uses Pure-Rust `reqwest + rustls` via our sanctioned `$0.00/mo` 9-key `abet-theoddsapi-proxy`
//! shared batch cache (zero OpenSSL 3 TLS errors, strict daily credit cap).

use reqwest::Client;

use crate::engines::theoddsapi_shared::{parse_oddsapi_sport_for_book, scrape_us_regulated_book};
use crate::engines::BookCycleResult;

pub async fn scrape_betmgm(client: &Client) -> BookCycleResult {
    scrape_us_regulated_book(client, "betmgm", "betmgm_us_proxy").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_betmgm_parser_extracts_h2h() {
        let events = vec![json!({
            "id": "mgm_ev_1",
            "away_team": "Seattle Seahawks",
            "home_team": "Philadelphia Eagles",
            "commence_time": "2026-12-20T18:00:00Z",
            "bookmakers": [{
                "key": "betmgm",
                "markets": [{"key": "h2h", "outcomes": [{"name": "Seattle Seahawks", "price": 1.13}, {"name": "Philadelphia Eagles", "price": 6.20}]}]
            }]
        })];
        let offers = parse_oddsapi_sport_for_book(&events, "betmgm", "betmgm", "football", "NFL", 1797500000000);
        assert_eq!(offers.len(), 2);
        assert!(offers.iter().all(|o| o.book == "betmgm"));
    }
}
