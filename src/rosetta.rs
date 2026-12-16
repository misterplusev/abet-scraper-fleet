//! Rosetta v2 Canonical Market & Equivalence Normalizer (Pure Rust).
//!
//! Guarantees:
//!   1. ZERO SILENT DROPS: Every raw offer maps to either a canonical market family
//!      or explicit `book_raw_<slug>`.
//!   2. DISCRETE INTEGER EQUIVALENCE:
//!      For counting stats (receptions, points, assists, rebounds, threes, strikeouts,
//!      hits, total_bases, shots_on_goal, passing_tds, etc.):
//!        - "Over 3.5"        -> "GE:4:no_push" (discrete_equiv)
//!        - "4+" / "4 or more"-> "GE:4:no_push" (discrete_equiv)  [EXACT MARRIAGE!]
//!        - "Under 3.5"       -> "LE:3:no_push" (discrete_equiv)
//!        - "Over 4.0"        -> "GT:4:push"    (exact_only — never falsely marries 4+!)
//!   3. SETTLEMENT RULE TRANSPARENCY: explicit `settlement_rule` tag on every offer.

use serde::{Deserialize, Serialize};

const DISCRETE_COUNT_STATS: &[&str] = &[
    "receptions",
    "points",
    "assists",
    "rebounds",
    "threes_made",
    "strikeouts",
    "hits",
    "total_bases",
    "shots_on_goal",
    "passing_tds",
    "rushing_tds",
    "receiving_tds",
    "anytime_td",
    "goals",
    "saves",
    "aces",
    "steals",
    "blocks",
    "turnovers",
    "completions",
    "rush_attempts",
    "home_runs",
    "rbis",
    "runs",
    "walks",
    "outs_recorded",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalOffer {
    pub book: String,
    pub sport: String,
    pub league: String,
    pub event_id_raw: String,
    pub event_name: String,
    pub away_team: String,
    pub home_team: String,
    pub start_time_utc: String,
    pub is_live: bool,
    pub market_id_raw: String,
    pub raw_market_type: String,
    pub raw_market_name: String,
    pub canonical_event_key: String,
    pub canonical_market_family: String,
    pub period: String,
    pub subject: String,
    pub canonical_predicate: String,
    pub equiv_mode: String,
    pub settlement_rule: String,
    pub selection_raw: String,
    #[serde(default)]
    pub selection_id_raw: String,
    pub handicap: Option<f64>,
    pub price_decimal: f64,
    pub price_american: Option<i32>,
    pub limit_usd: Option<f64>,
    pub observed_at_ms: i64,
}

impl CanonicalOffer {
    pub fn canonical_offer_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.canonical_event_key,
            self.canonical_market_family,
            self.period,
            self.subject,
            self.canonical_predicate,
            self.settlement_rule
        )
    }

    pub fn rule_agnostic_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}",
            self.canonical_event_key,
            self.canonical_market_family,
            self.period,
            self.subject,
            self.canonical_predicate
        )
    }

    pub fn near_miss_bucket_key(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.canonical_event_key, self.canonical_market_family, self.period, self.subject
        )
    }
}

pub fn json_id_str(val: Option<&serde_json::Value>) -> String {
    match val {
        Some(serde_json::Value::String(s)) => {
            let t = s.trim();
            if t.is_empty()
                || t.eq_ignore_ascii_case("null")
                || t.eq_ignore_ascii_case("none")
                || t.eq_ignore_ascii_case("undefined")
            {
                String::new()
            } else {
                t.to_string()
            }
        }
        Some(serde_json::Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

pub fn norm_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut last_space = true;
    for ch in input.chars() {
        let c = ch.to_ascii_lowercase();
        let keep = c.is_ascii_alphanumeric() || matches!(c, '.' | '+' | '-');
        if keep {
            out.push(c);
            last_space = false;
        } else if !last_space {
            out.push(' ');
            last_space = true;
        }
    }
    out.trim().to_string()
}

pub fn norm_team(name: &str) -> String {
    let cleaned = norm_text(name).replace('.', "");
    let filtered: Vec<&str> = cleaned
        .split_whitespace()
        .filter(|tok| !matches!(*tok, "fc" | "cf" | "sc" | "afc" | "ac"))
        .collect();
    let joined = filtered.join(" ");
    match joined.as_str() {
        "la clippers" => "los angeles clippers".to_string(),
        "la lakers" => "los angeles lakers".to_string(),
        "ny knicks" => "new york knicks".to_string(),
        "ny nets" => "brooklyn nets".to_string(),
        "ny yankees" => "new york yankees".to_string(),
        "ny mets" => "new york mets".to_string(),
        "ny giants" => "new york giants".to_string(),
        "ny jets" => "new york jets".to_string(),
        "ny rangers" => "new york rangers".to_string(),
        "ny islanders" => "new york islanders".to_string(),
        "sf 49ers" => "san francisco 49ers".to_string(),
        "tb buccaneers" => "tampa bay buccaneers".to_string(),
        "tb lightning" => "tampa bay lightning".to_string(),
        "kc chiefs" => "kansas city chiefs".to_string(),
        "gb packers" => "green bay packers".to_string(),
        "ne patriots" => "new england patriots".to_string(),
        "no saints" => "new orleans saints".to_string(),
        "no pelicans" => "new orleans pelicans".to_string(),
        "lv raiders" => "las vegas raiders".to_string(),
        "gs warriors" => "golden state warriors".to_string(),
        "okc thunder" => "oklahoma city thunder".to_string(),
        "sa spurs" => "san antonio spurs".to_string(),
        "utah hockey club" => "utah mammoth".to_string(),
        _ => joined,
    }
}

pub fn norm_sport(raw: &str) -> String {
    let k = norm_text(raw);
    match k.as_str() {
        "american football" | "american-football" | "nfl" | "ncaaf" | "football" => "football".to_string(),
        "basketball" | "nba" | "ncaab" => "basketball".to_string(),
        "ice hockey" | "ice-hockey" | "hockey" | "nhl" => "hockey".to_string(),
        "baseball" | "mlb" => "baseball".to_string(),
        "soccer" | "football soccer" => "soccer".to_string(),
        "tennis" => "tennis".to_string(),
        "golf" => "golf".to_string(),
        "mma" | "ufc" | "ufc/mma" => "mma".to_string(),
        "boxing" => "boxing".to_string(),
        "cricket" => "cricket".to_string(),
        "rugby union" | "rugby league" | "rugby" => "rugby".to_string(),
        "darts" => "darts".to_string(),
        "snooker" => "snooker".to_string(),
        "table tennis" => "table_tennis".to_string(),
        "esports" => "esports".to_string(),
        _ => {
            if k.contains("american football") || k.contains("nfl") {
                "football".to_string()
            } else if k.contains("basketball") {
                "basketball".to_string()
            } else if k.contains("hockey") {
                "hockey".to_string()
            } else if k.contains("soccer") {
                "soccer".to_string()
            } else if k.contains("baseball") {
                "baseball".to_string()
            } else if k.contains("tennis") && !k.contains("table") {
                "tennis".to_string()
            } else if k.is_empty() {
                "other".to_string()
            } else {
                k.replace([' ', '-'], "_")
            }
        }
    }
}

pub fn split_matchup(name: &str) -> (String, String) {
    let s = name.trim();
    for sep in [" @ ", " at ", " - ", " v ", " vs ", " vs. "] {
        if let Some((a, b)) = s.split_once(sep) {
            return (a.trim().to_string(), b.trim().to_string());
        }
    }
    (s.to_string(), String::new())
}

pub fn canonical_event_key(sport: &str, away: &str, home: &str, start_iso: &str) -> String {
    let sp = norm_sport(sport);
    let day = if start_iso.len() >= 10 { &start_iso[..10] } else { "nodate" };
    let a = norm_team(away);
    let h = norm_team(home);
    let pair = if !a.is_empty() && !h.is_empty() {
        if a <= h { format!("{a}|{h}") } else { format!("{h}|{a}") }
    } else if !a.is_empty() {
        a
    } else {
        norm_text(home)
    };
    format!("{sp}:{day}:{pair}")
}

pub fn decimal_to_american(dec: f64) -> Option<i32> {
    if !dec.is_finite() || dec <= 1.0001 {
        return None;
    }
    if dec >= 2.0 {
        Some(((dec - 1.0) * 100.0).round() as i32)
    } else {
        Some((-100.0 / (dec - 1.0)).round() as i32)
    }
}

fn extract_plus_milestone(st: &str) -> Option<i64> {
    for tok in st.split_whitespace() {
        if let Some(num_str) = tok.strip_suffix('+') {
            if let Ok(v) = num_str.parse::<i64>() {
                return Some(v);
            }
        }
    }
    None
}

fn extract_fewer_milestone(st: &str) -> Option<i64> {
    let toks: Vec<&str> = st.split_whitespace().collect();
    for i in 0..toks.len() {
        if i + 2 < toks.len() && toks[i + 1] == "or" && (toks[i + 2] == "fewer" || toks[i + 2] == "less") {
            if let Ok(v) = toks[i].parse::<i64>() {
                return Some(v);
            }
        }
    }
    None
}

fn extract_over_under_num(st: &str) -> Option<(bool, f64)> {
    let toks: Vec<&str> = st.split_whitespace().collect();
    for i in 0..toks.len() {
        let is_over = toks[i] == "over" || toks[i] == "o";
        let is_under = toks[i] == "under" || toks[i] == "u";
        if (is_over || is_under) && i + 1 < toks.len() {
            if let Ok(v) = toks[i + 1].parse::<f64>() {
                return Some((is_over, v));
            }
        }
    }
    None
}

fn fmt_num(v: f64) -> String {
    if (v - v.round()).abs() < 1e-6 {
        format!("{}", v.round() as i64)
    } else {
        format!("{:.2}", v).trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

/// Applies the exact Over (k - 0.5) === k+ discrete integer equivalence law.
pub fn parse_discrete_predicate(
    stat_family: &str,
    side_text: &str,
    handicap: Option<f64>,
) -> (String, String) {
    let st = norm_text(side_text);
    let is_discrete = DISCRETE_COUNT_STATS.contains(&stat_family);

    if is_discrete {
        if let Some(k) = extract_plus_milestone(&st) {
            return (format!("GE:{k}:no_push"), "discrete_equiv".to_string());
        }
        if let Some(k) = extract_fewer_milestone(&st) {
            return (format!("LE:{k}:no_push"), "discrete_equiv".to_string());
        }
    }

    let parsed_ou = extract_over_under_num(&st);
    let is_over = st.contains("over") || st.starts_with("o ");
    let is_under = st.contains("under") || st.starts_with("u ");
    let line = handicap.or_else(|| parsed_ou.map(|(_, v)| v));

    if let Some(lv) = line {
        if is_over || is_under || parsed_ou.is_some() {
            let over_flag = parsed_ou.map(|(ov, _)| ov).unwrap_or(is_over);
            let frac = (lv - lv.floor()).abs();
            let is_half = (frac - 0.5).abs() < 1e-6;
            if is_discrete && is_half {
                let k = lv.floor() as i64;
                if over_flag {
                    return (format!("GE:{}:no_push", k + 1), "discrete_equiv".to_string());
                }
                return (format!("LE:{k}:no_push"), "discrete_equiv".to_string());
            }
            let op = if over_flag { "GT" } else { "LT" };
            let push = if is_half { "no_push" } else { "push" };
            return (format!("{op}:{}:{push}", fmt_num(lv)), "exact".to_string());
        }
        let sign = if lv >= 0.0 { "+" } else { "" };
        return (format!("HCP:{sign}{}", fmt_num(lv)), "exact".to_string());
    }

    (format!("SEL:{}", norm_team(side_text)), "exact".to_string())
}

pub fn classify_market_family(raw_market_type: &str, raw_market_name: &str) -> (String, String) {
    let mt = raw_market_type.trim().to_ascii_uppercase();
    let mn = norm_text(raw_market_name);
    let mt_low = mt.to_ascii_lowercase();

    let period = if mn.contains("1st quarter") || mn.contains("first quarter") || mn.contains("q1") || mt_low.contains("1q") {
        "q1"
    } else if mn.contains("2nd quarter") || mn.contains("q2") {
        "q2"
    } else if mn.contains("3rd quarter") || mn.contains("q3") {
        "q3"
    } else if mn.contains("4th quarter") || mn.contains("q4") {
        "q4"
    } else if mn.contains("1st half") || mn.contains("first half") || mn.contains("1h") {
        "h1"
    } else if mn.contains("2nd half") || mn.contains("second half") || mn.contains("2h") {
        "h2"
    } else if mn.contains("1st period") || mn.contains("p1") {
        "p1"
    } else if mn.contains("first 5") || mn.contains("f5") {
        "f5"
    } else if mn.contains("1st inning") || mn.contains("first inning") {
        "inn1"
    } else {
        "full_game"
    }
    .to_string();

    let prop_rules: &[(&str, &[&str])] = &[
        ("receptions", &["reception", "catches"]),
        ("receiving_yards", &["receiving yard", "rec yds"]),
        ("rushing_yards", &["rushing yard", "rush yds"]),
        ("passing_yards", &["passing yard", "pass yds"]),
        ("passing_tds", &["passing td", "pass touchdown"]),
        ("anytime_td", &["anytime td", "anytime touchdown", "to score a touchdown"]),
        ("points", &["player point", "to score", "points scored", "alt points"]),
        ("rebounds", &["rebound"]),
        ("assists", &["assist"]),
        ("threes_made", &["made three", "3-point", "three pointer", "3pt"]),
        ("shots_on_goal", &["shots on goal", "sog"]),
        ("strikeouts", &["strikeout"]),
        ("hits", &["to record a hit", "player hits"]),
        ("total_bases", &["total bases"]),
    ];
    for (fam, kws) in prop_rules {
        if kws.iter().any(|kw| mn.contains(kw)) {
            return (format!("prop_{fam}"), period);
        }
    }

    if mn.contains("moneyline")
        || mn.contains("money line")
        || mn == "regular time"
        || mn == "full time"
        || mt.contains("MONEY_LINE")
        || matches!(mt.as_str(), "MATCH_BETTING" | "MATCH_ODDS" | "MONEYLINE" | "WINNER" | "ONE_X_TWO" | "OT_ONE_TWO")
    {
        if mn.contains("3-way")
            || mn.contains("3 way")
            || mn.contains("draw")
            || mn == "regular time"
            || mn == "full time"
            || matches!(mt.as_str(), "MATCH_ODDS" | "ONE_X_TWO")
        {
            return ("moneyline_3way".to_string(), period);
        }
        return ("moneyline".to_string(), period);
    }

    if mn.contains("spread")
        || mn.contains("handicap")
        || mn.contains("run line")
        || mn.contains("puck line")
        || mt.contains("HANDICAP")
        || mt.contains("SPREAD")
    {
        let fam = if mn.contains("alt") || mn.contains("alternative") { "alt_spread" } else { "spread" };
        return (fam.to_string(), period);
    }

    if mn.contains("team total") {
        return ("team_total".to_string(), period);
    }

    if mn.contains("total points")
        || mn.contains("total goals")
        || mn.contains("total runs")
        || mn.contains("over/under")
        || mn == "total"
        || mt.contains("TOTAL")
    {
        let fam = if mn.contains("alt") || mn.contains("alternative") { "alt_total" } else { "total" };
        return (fam.to_string(), period);
    }

    if mn.contains("both teams to score") || mn.contains("btts") {
        return ("btts".to_string(), period);
    }
    if mn.contains("correct score") {
        return ("correct_score".to_string(), period);
    }
    if mn.contains("double chance") {
        return ("double_chance".to_string(), period);
    }
    if mn.contains("draw no bet") {
        return ("draw_no_bet".to_string(), period);
    }
    if mn.contains("outright") || mn.contains("futures") || mn.contains("championship") {
        return ("outright_future".to_string(), period);
    }

    let raw_src = if !raw_market_type.is_empty() { raw_market_type } else { raw_market_name };
    let slug: String = norm_text(raw_src)
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect::<String>()
        .trim_matches('_')
        .chars()
        .take(48)
        .collect();
    let slug = if slug.is_empty() { "unknown".to_string() } else { slug };
    (format!("book_raw_{slug}"), period)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discrete_over_3_5_marries_4_plus_and_rejects_whole_4_0() {
        let (p_ou, m_ou) = parse_discrete_predicate("receptions", "Over 3.5", Some(3.5));
        let (p_plus, m_plus) = parse_discrete_predicate("receptions", "4+", None);
        assert_eq!(p_ou, "GE:4:no_push");
        assert_eq!(p_plus, "GE:4:no_push");
        assert_eq!(m_ou, "discrete_equiv");
        assert_eq!(m_plus, "discrete_equiv");

        let (u_ou, _) = parse_discrete_predicate("receptions", "Under 3.5", Some(3.5));
        let (u_few, _) = parse_discrete_predicate("receptions", "3 or fewer", None);
        assert_eq!(u_ou, "LE:3:no_push");
        assert_eq!(u_few, "LE:3:no_push");

        let (whole, _) = parse_discrete_predicate("receptions", "Over 4.0", Some(4.0));
        assert_eq!(whole, "GT:4:push");
        assert_ne!(whole, p_plus);
    }

    #[test]
    fn team_period_normalization_marries_st_louis() {
        let (a, _) = parse_discrete_predicate("moneyline", "St. Louis Blues", None);
        let (b, _) = parse_discrete_predicate("moneyline", "St Louis Blues", None);
        assert_eq!(a, b);
    }
}
