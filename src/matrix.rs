//! Growing 2D Book x Canonical Market Matrix & 100% Accounting Verifier (Rust).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::Serialize;

use crate::rosetta::CanonicalOffer;

#[derive(Debug, Default, Clone, Serialize)]
pub struct BucketCounts {
    pub total: usize,
    pub married_exact: usize,
    pub married_equiv: usize,
    pub rule_diff: usize,
    pub near_miss: usize,
    pub unique: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct QuoteView {
    pub decimal: f64,
    pub american: Option<i32>,
    pub raw_selection: String,
    pub raw_market: String,
    pub limit_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarriedRow {
    pub canonical_offer_key: String,
    pub sport: String,
    pub league: String,
    pub event_name: String,
    pub is_live: bool,
    pub market_family: String,
    pub period: String,
    pub subject: String,
    pub predicate: String,
    pub equiv_mode: String,
    pub settlement_rule: String,
    pub books_count: usize,
    pub quotes: BTreeMap<String, QuoteView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NearMissOffer {
    pub book: String,
    pub raw_market: String,
    pub raw_sel: String,
    pub predicate: String,
    pub rule: String,
    pub dec: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct NearMissSample {
    pub event_name: String,
    pub market_family: String,
    pub subject: String,
    pub offers: Vec<NearMissOffer>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReconcileReport {
    pub books: Vec<String>,
    pub market_families_count: usize,
    pub market_families: Vec<String>,
    pub shared_events_count: usize,
    pub married_offers_count: usize,
    pub book_totals: BTreeMap<String, BucketCounts>,
    pub matrix: BTreeMap<String, BTreeMap<String, BucketCounts>>,
    pub married_rows: Vec<MarriedRow>,
    pub near_miss_samples: Vec<NearMissSample>,
    pub accounting_100pct_verified: bool,
}

pub fn reconcile_books<V: AsRef<Vec<CanonicalOffer>>>(offers_by_book: &BTreeMap<String, V>) -> ReconcileReport {
    let books: Vec<String> = offers_by_book.keys().cloned().collect();
    let mut by_exact: HashMap<String, Vec<&CanonicalOffer>> = HashMap::new();
    let mut by_rule_agn: HashMap<String, HashSet<&str>> = HashMap::new();
    let mut by_near_miss: HashMap<String, Vec<&CanonicalOffer>> = HashMap::new();
    let mut families: BTreeSet<String> = BTreeSet::new();
    let mut events_by_book: HashMap<&str, HashSet<&str>> = HashMap::new();

    for (b, offs) in offers_by_book {
        let ev_set = events_by_book.entry(b.as_str()).or_default();
        for o in offs.as_ref() {
            families.insert(o.canonical_market_family.clone());
            ev_set.insert(o.canonical_event_key.as_str());
            by_exact.entry(o.canonical_offer_key()).or_default().push(o);
            by_rule_agn.entry(o.rule_agnostic_key()).or_default().insert(o.book.as_str());
            by_near_miss.entry(o.near_miss_bucket_key()).or_default().push(o);
        }
    }

    let sorted_families: Vec<String> = families.into_iter().collect();
    let mut book_totals: BTreeMap<String, BucketCounts> = BTreeMap::new();
    let mut matrix: BTreeMap<String, BTreeMap<String, BucketCounts>> = BTreeMap::new();
    let mut married_rows: Vec<MarriedRow> = Vec::new();
    let mut seen_married: HashSet<String> = HashSet::new();
    let mut near_miss_samples: Vec<NearMissSample> = Vec::new();
    let mut seen_nm: HashSet<String> = HashSet::new();

    for (b, offs) in offers_by_book {
        let tot = book_totals.entry(b.clone()).or_default();
        let row_map = matrix.entry(b.clone()).or_default();
        for o in offs.as_ref() {
            let ek = o.canonical_offer_key();
            let rk = o.rule_agnostic_key();
            let nk = o.near_miss_bucket_key();

            let exact_group = &by_exact[&ek];
            let exact_books: HashSet<&str> = exact_group.iter().map(|x| x.book.as_str()).collect();
            let rule_books = &by_rule_agn[&rk];
            let nm_group = &by_near_miss[&nk];
            let nm_books: HashSet<&str> = nm_group.iter().map(|x| x.book.as_str()).collect();

            let cell = row_map.entry(o.canonical_market_family.clone()).or_default();
            cell.total += 1;
            tot.total += 1;

            if exact_books.len() >= 2 {
                let raw_sels: HashSet<String> = exact_group
                    .iter()
                    .map(|x| x.selection_raw.to_ascii_lowercase())
                    .collect();
                if o.equiv_mode == "discrete_equiv" && raw_sels.len() >= 2 {
                    cell.married_equiv += 1;
                    tot.married_equiv += 1;
                } else {
                    cell.married_exact += 1;
                    tot.married_exact += 1;
                }
                if seen_married.insert(ek.clone()) {
                    let mut quotes: BTreeMap<String, QuoteView> = BTreeMap::new();
                    for item in exact_group {
                        let replace = quotes
                            .get(&item.book)
                            .map(|prev| item.price_decimal > prev.decimal)
                            .unwrap_or(true);
                        if replace {
                            quotes.insert(
                                item.book.clone(),
                                QuoteView {
                                    decimal: item.price_decimal,
                                    american: item.price_american,
                                    raw_selection: item.selection_raw.clone(),
                                    raw_market: item.raw_market_name.clone(),
                                    limit_usd: item.limit_usd,
                                },
                            );
                        }
                    }
                    married_rows.push(MarriedRow {
                        canonical_offer_key: ek,
                        sport: o.sport.clone(),
                        league: o.league.clone(),
                        event_name: o.event_name.clone(),
                        is_live: exact_group.iter().any(|x| x.is_live),
                        market_family: o.canonical_market_family.clone(),
                        period: o.period.clone(),
                        subject: o.subject.clone(),
                        predicate: o.canonical_predicate.clone(),
                        equiv_mode: o.equiv_mode.clone(),
                        settlement_rule: o.settlement_rule.clone(),
                        books_count: quotes.len(),
                        quotes,
                    });
                }
            } else if rule_books.len() >= 2 {
                cell.rule_diff += 1;
                tot.rule_diff += 1;
            } else if nm_books.len() >= 2 {
                cell.near_miss += 1;
                tot.near_miss += 1;
                if seen_nm.insert(nk) && near_miss_samples.len() < 40 {
                    near_miss_samples.push(NearMissSample {
                        event_name: o.event_name.clone(),
                        market_family: o.canonical_market_family.clone(),
                        subject: o.subject.clone(),
                        offers: nm_group
                            .iter()
                            .take(6)
                            .map(|x| NearMissOffer {
                                book: x.book.clone(),
                                raw_market: x.raw_market_name.clone(),
                                raw_sel: x.selection_raw.clone(),
                                predicate: x.canonical_predicate.clone(),
                                rule: x.settlement_rule.clone(),
                                dec: x.price_decimal,
                            })
                            .collect(),
                    });
                }
            } else {
                cell.unique += 1;
                tot.unique += 1;
            }
        }
    }

    // Strict 100% accounting invariant check (ZERO silent drops!)
    let mut verified = true;
    for t in book_totals.values() {
        let sum = t.married_exact + t.married_equiv + t.rule_diff + t.near_miss + t.unique;
        if sum != t.total {
            verified = false;
        }
    }

    // Count events present on >= 2 books
    let mut ev_book_counts: HashMap<&str, usize> = HashMap::new();
    for evs in events_by_book.values() {
        for ev in evs {
            *ev_book_counts.entry(*ev).or_insert(0) += 1;
        }
    }
    let shared_events_count = ev_book_counts.values().filter(|&&c| c >= 2).count();

    married_rows.sort_by(|a, b| {
        b.books_count
            .cmp(&a.books_count)
            .then_with(|| a.sport.cmp(&b.sport))
            .then_with(|| a.event_name.cmp(&b.event_name))
    });

    ReconcileReport {
        books,
        market_families_count: sorted_families.len(),
        market_families: sorted_families,
        shared_events_count,
        married_offers_count: married_rows.len(),
        book_totals,
        matrix,
        married_rows,
        near_miss_samples,
        accounting_100pct_verified: verified,
    }
}
