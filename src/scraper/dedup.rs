use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use regex::Regex;

use crate::models::{ExistingArticleRef, NewArticle};

const STOP_WORDS: &[&str] = &[
    "in", "the", "a", "an", "on", "for", "at", "by", "with", "is", "are", "was", "were",
    "of", "to", "and", "from", "as", "into", "over", "after", "amid", "its", "their",
    "this", "that", "has", "have", "had", "will", "may", "can", "also", "been", "be",
    "ltd", "limited", "corp", "corporation", "enterprises", "enterprise", "co", "plc",
    "pvt", "private", "inc", "share", "shares", "stock", "stocks", "price", "prices",
    "today", "live", "updates", "update", "market", "markets", "news", "report", "reports",
    "latest", "day", "company", "companies", "bse", "nse", "analysts", "analyst", "says",
    "said", "new", "here", "all", "about", "more", "per", "cent", "via", "under", "out",
];

const TRACKING_PARAMS: &[&str] = &[
    "fbclid", "gclid", "yclid", "dclid", "msclkid", "mc_cid", "mc_eid",
    "ref", "ref_src", "ref_url", "source", "src", "oc", "sr_share", "smid",
    "amp", "outputtype", "guccounter", "guce_referrer", "guce_referrer_sig",
    "ns_mchannel", "ns_source", "ns_campaign", "ns_linkname", "ns_fee",
    "igshid", "si", "s", "ved", "usg", "ei", "client",
];

const HIGH_SIGNAL_EVENT_CATS: &[&str] = &[
    "earnings",
    "dividend",
    "deal",
    "regulatory",
    "corporate_action",
    "board_meeting",
];

#[derive(Debug, Default, Clone)]
pub struct DedupStats {
    pub url_dups: usize,
    pub exact_fp_dups: usize,
    pub liveblog_dups: usize,
    pub market_wrap_dups: usize,
    pub simhash_dups: usize,
    pub similarity_dups: usize,
    pub numeric_event_dups: usize,
    pub cross_bucket_dups: usize,
}

impl DedupStats {
    pub fn total_dropped(&self) -> usize {
        self.url_dups
            + self.exact_fp_dups
            + self.liveblog_dups
            + self.market_wrap_dups
            + self.simhash_dups
            + self.similarity_dups
            + self.numeric_event_dups
            + self.cross_bucket_dups
    }
}

fn boilerplate_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\s*[-|:]\s*(The\s+)?(Economic Times|Moneycontrol|Livemint|NDTV Profit|Business Standard|Reuters|Bloomberg|Times of India|Mint|Zee Business|Financial Express|CNBC[\s-]?TV18|Hindu BusinessLine|BusinessLine|PTI|ANI|ETNow|ET Markets).*$",
        )
        .expect("valid boilerplate regex")
    })
}

fn leading_prefix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)^(live updates?|stock price live|market highlights|share price today|breaking news|breaking|update|exclusive|watch|read|explained|alert)\s*[:|-]\s*",
        )
        .expect("valid leading prefix regex")
    })
}

fn money_unit_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:₹|rs\.?|inr|rupees?|\$|usd)\s*(\d[\d,]*(?:\.\d+)?)(?:\s*(crores?|cr|lakhs?|lacs?|billions?|bn|millions?|mn)\b)?\.?",
        )
        .expect("valid money unit regex")
    })
}

fn pct_unit_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(\d[\d,]*(?:\.\d+)?)\s*(%|(?:percent|percentage|pct)\b)")
            .expect("valid pct unit regex")
    })
}

fn qty_unit_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(\d[\d,]*(?:\.\d+)?)\s*(crores?|cr|lakhs?|lacs?|billions?|bn|millions?|mn)\b\.?")
            .expect("valid qty unit regex")
    })
}

fn token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[a-z0-9]{2,}").expect("valid token regex"))
}

fn liveblog_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(live updates?|share price today live|stock price live|live ?blog)\b")
            .expect("valid liveblog regex")
    })
}

fn market_wrap_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(market wrap|closing bell|opening bell|morning bell|mid[\s-]?day mood|stock market highlights|sensex.*nifty.*(today|closes?|ends?|opens?))\b",
        )
        .expect("valid market wrap regex")
    })
}

fn numeric_sig_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^(?:inr|usd)?\d+(?:\.\d+)?(?:cr|lakh|bn|mn|pct)$|^(?:inr|usd)\d+(?:\.\d+)?$")
            .expect("valid numeric sig regex")
    })
}

/// Canonicalizes a URL by lowercasing scheme/host, removing `www.`, stripping tracking
/// parameters, removing `/amp` suffixes, normalizing trailing slashes, and stripping
/// fragments (except for NSE corporate actions which encode unique identity in `#...`).
pub fn canonicalize_url(raw: &str, preserve_fragment: bool) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    let (without_frag, frag) = match trimmed.split_once('#') {
        Some((before, after)) => (before, Some(after)),
        None => (trimmed, None),
    };

    let (base, query) = match without_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (without_frag, None),
    };

    let (scheme, rest) = match base.split_once("://") {
        Some((s, r)) => (s.to_ascii_lowercase(), r),
        None => return trimmed.to_string(),
    };

    let (host_raw, path_raw) = match rest.split_once('/') {
        Some((h, p)) => (h, format!("/{p}")),
        None => (rest, "/".to_string()),
    };

    let host_lower = host_raw.to_ascii_lowercase();
    let host = host_lower.strip_prefix("www.").unwrap_or(&host_lower);

    let mut path = path_raw;
    if path.ends_with("/amp/") {
        path = path.trim_end_matches("/amp/").to_string();
    } else if path.ends_with("/amp") && path.len() > 4 {
        path = path.trim_end_matches("/amp").to_string();
    }
    if path.len() > 1 {
        path = path.trim_end_matches('/').to_string();
    }
    if path.is_empty() {
        path = "/".to_string();
    }

    let mut kept_params: Vec<String> = Vec::new();
    if let Some(q) = query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let key = pair.split_once('=').map(|(k, _)| k).unwrap_or(pair);
            let k_lower = key.to_ascii_lowercase();
            if k_lower.starts_with("utm_") || TRACKING_PARAMS.contains(&k_lower.as_str()) {
                continue;
            }
            kept_params.push(pair.to_string());
        }
        kept_params.sort();
    }

    let mut out = format!("{scheme}://{host}{path}");
    if !kept_params.is_empty() {
        out.push('?');
        out.push_str(&kept_params.join("&"));
    }
    if preserve_fragment {
        if let Some(f) = frag {
            if !f.is_empty() {
                out.push('#');
                out.push_str(f);
            }
        }
    }
    out
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn normalize_unit_suffix(raw: &str) -> &'static str {
    let l = raw.to_ascii_lowercase();
    if l.starts_with("cr") {
        "cr"
    } else if l.starts_with("la") {
        "lakh"
    } else if l.starts_with("bi") || l == "bn" {
        "bn"
    } else if l.starts_with("mi") || l == "mn" {
        "mn"
    } else {
        ""
    }
}

fn fold_financial_synonym(tok: &str) -> &str {
    match tok {
        "bags" | "bagged" | "bag" | "wins" | "won" | "win" | "secures" | "secured" | "secure"
        | "clinches" | "clinched" | "clinch" | "awarded" | "awards" | "receives" | "received"
        | "lands" | "landed" | "nabs" | "nabbed" => "win",

        "contract" | "contracts" | "order" | "orders" | "mandate" | "mandates" | "tender"
        | "tenders" | "deal" | "deals" | "loa" => "order",

        "profit" | "profits" | "pat" | "earnings" | "bottomline" | "netprofit" => "profit",
        "revenue" | "revenues" | "topline" | "sales" | "turnover" => "revenue",

        "surge" | "surges" | "surged" | "jump" | "jumps" | "jumped" | "soar" | "soars"
        | "soared" | "rise" | "rises" | "rose" | "climb" | "climbs" | "climbed" | "gain"
        | "gains" | "gained" | "grow" | "grows" | "grew" | "growth" | "rally" | "rallies"
        | "rallied" | "zoom" | "zooms" | "zoomed" | "up" | "higher" => "rise",

        "fall" | "falls" | "fell" | "drop" | "drops" | "dropped" | "slump" | "slumps"
        | "slumped" | "tumble" | "tumbles" | "tumbled" | "plunge" | "plunges" | "plunged"
        | "decline" | "declines" | "declined" | "slip" | "slips" | "slipped" | "tank"
        | "tanks" | "tanked" | "crash" | "crashes" | "crashed" | "dip" | "dips" | "dipped"
        | "lower" | "down" => "fall",

        "acquire" | "acquires" | "acquired" | "acquisition" | "buyout" | "takeover" | "buys"
        | "bought" => "acquire",

        "merge" | "merges" | "merged" | "merger" | "amalgamate" | "amalgamates"
        | "amalgamated" | "amalgamation" => "merge",

        "demerge" | "demerges" | "demerged" | "demerger" | "spinoff" => "demerge",
        "divest" | "divests" | "divested" | "divestment" | "sells" | "sold" => "sell",
        "stake" | "stakes" | "holding" | "holdings" => "stake",

        "resign" | "resigns" | "resigned" | "resignation" | "quits" | "quit" | "exit"
        | "exits" | "exited" => "resign",

        "appoint" | "appoints" | "appointed" | "appointment" | "names" | "named" | "inducts"
        | "inducted" => "appoint",

        "downgrade" | "downgrades" | "downgraded" | "slash" | "slashes" | "slashed" | "cut"
        | "cuts" => "cut",

        "upgrade" | "upgrades" | "upgraded" | "hike" | "hikes" | "hiked" | "raise" | "raises"
        | "raised" => "raise",

        "dividend" | "dividends" => "dividend",
        "buyback" | "buybacks" | "repurchase" => "buyback",
        "split" | "splits" => "split",
        "bonus" | "bonuses" => "bonus",
        "penalty" | "penalties" | "fine" | "fines" | "fined" => "penalty",
        "probe" | "probes" | "investigation" | "investigate" | "investigating" => "probe",
        "launch" | "launches" | "launched" | "unveil" | "unveils" | "unveiled" => "launch",
        "approve" | "approves" | "approved" | "approval" | "nod" | "clears" | "cleared"
        | "clearance" => "approve",
        "quarter" | "quarterly" => "quarter",
        "fiscal" | "financial" => "fiscal",
        "year" | "yearly" | "annual" | "yoy" => "annual",
        "india" | "indian" => "india",
        "uk" | "britain" | "british" | "europe" | "european" => "uk",
        "us" | "usa" | "american" => "us",
        "bank" | "banks" | "banking" => "bank",
        "expand" | "expands" | "expanded" | "expansion" | "capex" => "capex",
        "board" | "directors" => "board",
        "announce" | "announces" | "announced" | "announcement" => "announce",
        "report" | "reports" | "reported" | "posts" | "posted" | "clocks" | "clocked" => "post",
        _ => tok,
    }
}

fn light_stem(tok: &str) -> String {
    // Preserve numbers, unit tokens, and short tokens untouched
    if tok.len() < 5 || tok.bytes().any(|b| b.is_ascii_digit()) {
        return tok.to_string();
    }
    if let Some(s) = tok.strip_suffix("ing") {
        if s.len() >= 4 {
            return s.to_string();
        }
    }
    if let Some(s) = tok.strip_suffix("ment") {
        if s.len() >= 4 {
            return s.to_string();
        }
    }
    if let Some(s) = tok.strip_suffix("ed") {
        if s.len() >= 4 {
            return s.to_string();
        }
    }
    if let Some(s) = tok.strip_suffix("es") {
        if s.len() >= 4 {
            return s.to_string();
        }
    }
    if let Some(s) = tok.strip_suffix('s') {
        if !tok.ends_with("ss") && s.len() >= 4 {
            return s.to_string();
        }
    }
    tok.to_string()
}

fn normalize_currency_and_units(text: &str) -> String {
    // Convert currency+amount+magnitude -> "inr1500cr" or "usd2bn" or "inr10"
    let step1 = money_unit_re().replace_all(text, |caps: &regex::Captures| {
        let full = caps.get(0).map(|m| m.as_str()).unwrap_or("");
        let prefix = if full.contains('$') || full.to_ascii_lowercase().contains("usd") {
            "usd"
        } else {
            "inr"
        };
        let num = caps
            .get(1)
            .map(|m| m.as_str().replace(',', ""))
            .unwrap_or_default();
        let unit = caps
            .get(2)
            .map(|m| normalize_unit_suffix(m.as_str()))
            .unwrap_or("");
        format!(" {prefix}{num}{unit} ")
    });

    // Convert percentages -> "12pct"
    let step2 = pct_unit_re().replace_all(&step1, |caps: &regex::Captures| {
        let num = caps
            .get(1)
            .map(|m| m.as_str().replace(',', ""))
            .unwrap_or_default();
        format!(" {num}pct ")
    });

    // Convert standalone magnitudes -> "1500cr"
    let step3 = qty_unit_re().replace_all(&step2, |caps: &regex::Captures| {
        let num = caps
            .get(1)
            .map(|m| m.as_str().replace(',', ""))
            .unwrap_or_default();
        let unit = caps
            .get(2)
            .map(|m| normalize_unit_suffix(m.as_str()))
            .unwrap_or("");
        format!(" {num}{unit} ")
    });

    step3.into_owned()
}

fn compute_simhash(unigrams: &HashSet<String>, bigrams: &HashSet<u64>) -> u64 {
    let mut weights = [0i32; 64];

    for tok in unigrams {
        let h = fnv1a_64(tok.as_bytes());
        // Give distinctive numeric facts extra weight in SimHash
        let w = if numeric_sig_re().is_match(tok) { 3 } else { 2 };
        for (bit, slot) in weights.iter_mut().enumerate() {
            if (h >> bit) & 1 == 1 {
                *slot += w;
            } else {
                *slot -= w;
            }
        }
    }

    for &bg in bigrams {
        for (bit, slot) in weights.iter_mut().enumerate() {
            if (bg >> bit) & 1 == 1 {
                *slot += 1;
            } else {
                *slot -= 1;
            }
        }
    }

    let mut out = 0u64;
    for (bit, &w) in weights.iter().enumerate() {
        if w > 0 {
            out |= 1u64 << bit;
        }
    }
    out
}

fn extract_entity_tokens(symbol: Option<&str>, title: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(sym) = symbol {
        let s = sym.trim().to_ascii_lowercase();
        if s.len() >= 2 {
            out.insert(s);
        }
    }
    // For NSE formatted titles ("Company Name: Desc"), strip company name words from intra-bucket scoring
    if let Some((prefix, _)) = title.split_once(':') {
        if prefix.len() <= 55 {
            for m in token_re().find_iter(&prefix.to_ascii_lowercase()) {
                let tok = m.as_str();
                if tok.len() >= 2 && !STOP_WORDS.contains(&tok) {
                    out.insert(tok.to_string());
                }
            }
        }
    }
    out
}

fn parse_epoch_secs(iso: &str) -> i64 {
    DateTime::parse_from_rfc3339(iso.trim())
        .map(|dt| dt.with_timezone(&Utc).timestamp())
        .unwrap_or_else(|_| Utc::now().timestamp())
}

#[derive(Clone)]
struct IndexedArticle {
    source: String,
    category: String,
    date_key: String,
    published_epoch: i64,
    exact_fp: u64,
    simhash: u64,
    global_simhash: u64,
    tokens: HashSet<String>,        // entity-stripped for intra-bucket comparisons
    global_tokens: HashSet<String>, // full canonical tokens for cross-bucket comparisons
    bigrams: HashSet<u64>,
    numeric_sigs: HashSet<String>,
    is_liveblog: bool,
    is_market_wrap: bool,
}

impl IndexedArticle {
    fn from_fields(
        title: &str,
        summary: Option<&str>,
        symbol: Option<&str>,
        source: &str,
        category: &str,
        published_at: &str,
    ) -> Self {
        let no_pub = boilerplate_re().replace(title, "");
        let clean_title = leading_prefix_re().replace(&no_pub, "");
        let normalized = normalize_currency_and_units(&clean_title).to_lowercase();

        let entity_tokens = extract_entity_tokens(symbol, title);

        let mut ordered_global: Vec<String> = Vec::new();
        let mut global_tokens: HashSet<String> = HashSet::new();
        let mut tokens: HashSet<String> = HashSet::new();
        let mut numeric_sigs: HashSet<String> = HashSet::new();

        for m in token_re().find_iter(&normalized) {
            let raw = m.as_str();
            if STOP_WORDS.contains(&raw) {
                continue;
            }
            let folded = fold_financial_synonym(raw);
            let canon = light_stem(folded);
            if numeric_sig_re().is_match(&canon) {
                numeric_sigs.insert(canon.clone());
            }
            ordered_global.push(canon.clone());
            global_tokens.insert(canon.clone());
            if !entity_tokens.contains(raw) && !entity_tokens.contains(canon.as_str()) {
                tokens.insert(canon);
            }
        }

        // Also harvest distinctive numeric signatures from summary (helps catch cross-feed numeric matches)
        if let Some(sum) = summary.filter(|s| !s.is_empty()) {
            let norm_sum = normalize_currency_and_units(sum).to_lowercase();
            for m in token_re().find_iter(&norm_sum) {
                let raw = m.as_str();
                if numeric_sig_re().is_match(raw) {
                    numeric_sigs.insert(raw.to_string());
                }
            }
        }

        // Exact normalized fingerprint (sorted unique global tokens)
        let mut sorted_fp_tokens: Vec<&str> = global_tokens.iter().map(String::as_str).collect();
        sorted_fp_tokens.sort_unstable();
        let exact_fp = fnv1a_64(sorted_fp_tokens.join(" ").as_bytes());

        // Adjacent token bigrams over ordered canonical tokens
        let mut bigrams: HashSet<u64> = HashSet::new();
        for pair in ordered_global.windows(2) {
            let mut key = String::with_capacity(pair[0].len() + pair[1].len() + 1);
            key.push_str(&pair[0]);
            key.push('_');
            key.push_str(&pair[1]);
            bigrams.insert(fnv1a_64(key.as_bytes()));
        }

        let simhash = compute_simhash(&tokens, &bigrams);
        let global_simhash = compute_simhash(&global_tokens, &bigrams);
        let date_key: String = published_at.chars().take(10).collect();

        Self {
            source: source.to_ascii_uppercase(),
            category: category.to_ascii_lowercase(),
            date_key,
            published_epoch: parse_epoch_secs(published_at),
            exact_fp,
            simhash,
            global_simhash,
            tokens,
            global_tokens,
            bigrams,
            numeric_sigs,
            is_liveblog: liveblog_re().is_match(title),
            is_market_wrap: market_wrap_re().is_match(title),
        }
    }
}

fn jaccard(a: &HashSet<String>, b: &HashSet<String>) -> (usize, f64) {
    if a.is_empty() || b.is_empty() {
        return (0, 0.0);
    }
    let inter = a.intersection(b).count();
    let union = a.len() + b.len() - inter;
    if union == 0 {
        (0, 0.0)
    } else {
        (inter, inter as f64 / union as f64)
    }
}

fn overlap_coeff(a: &HashSet<String>, b: &HashSet<String>) -> (usize, usize, f64) {
    let min_len = a.len().min(b.len());
    if min_len == 0 {
        return (0, 0, 0.0);
    }
    let inter = a.intersection(b).count();
    (inter, min_len, inter as f64 / min_len as f64)
}

fn dice_u64(a: &HashSet<u64>, b: &HashSet<u64>) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let inter = a.intersection(b).count();
    (2.0 * inter as f64) / (a.len() + b.len()) as f64
}

fn source_priority(source: &str) -> i32 {
    let s = source.to_ascii_uppercase();
    if s == "NSE" {
        100
    } else if s == "NSE CORPORATE ACTION" {
        95
    } else if s.contains("ECONOMIC TIMES") {
        80
    } else if s.contains("BUSINESS STANDARD") {
        75
    } else if s.contains("MONEYCONTROL") {
        70
    } else if s.contains("LIVEMINT") || s == "MINT" {
        65
    } else if s.contains("BUSINESSLINE") {
        65
    } else if s.contains("FINANCIAL EXPRESS") || s.contains("CNBC") {
        62
    } else if s.contains("NDTV PROFIT") {
        60
    } else if s.contains("REUTERS") || s.contains("BLOOMBERG") {
        55
    } else {
        50
    }
}

fn is_official_source(source_up: &str) -> bool {
    source_up == "NSE" || source_up == "NSE CORPORATE ACTION" || source_up == "BSE"
}

fn entity_bucket(isin: Option<&str>, symbol: Option<&str>) -> String {
    if let Some(i) = isin.map(str::trim).filter(|s| !s.is_empty()) {
        return format!("ISIN:{i}");
    }
    if let Some(s) = symbol.map(str::trim).filter(|s| !s.is_empty()) {
        return format!("SYM:{s}");
    }
    "MARKET".to_string()
}

fn winner_rank(art: &NewArticle, quality_score: i32) -> i32 {
    let src_score = source_priority(&art.source) * 10;
    let sym_bonus = if art.symbol.is_some() { 150 } else { 0 };
    let isin_bonus = if art.isin.is_some() { 50 } else { 0 };
    let summary_bonus = art.summary.as_deref().map(|s| s.len().min(300) as i32 / 15).unwrap_or(0);
    src_score + sym_bonus + isin_bonus + quality_score.clamp(-50, 150) + summary_bonus
}

fn check_same_bucket_dup(cand: &IndexedArticle, seen: &IndexedArticle, stats: &mut DedupStats) -> bool {
    let diff_secs = (cand.published_epoch - seen.published_epoch).abs();
    let both_official = is_official_source(&cand.source) && is_official_source(&seen.source);

    // Stage 2: Normalized exact title fingerprint
    if cand.exact_fp == seen.exact_fp && !cand.global_tokens.is_empty() {
        let max_window = if both_official { 24 * 3600 } else { 7 * 24 * 3600 };
        if diff_secs <= max_window || (both_official && cand.date_key == seen.date_key) {
            stats.exact_fp_dups += 1;
            return true;
        }
    }

    // Never collapse two *distinct* official exchange filings (e.g., two different PDFs on same day)
    if both_official {
        return false;
    }

    // Stage 3: Liveblog throttle (at most 1 per entity per day)
    if cand.is_liveblog && seen.is_liveblog && cand.date_key == seen.date_key {
        stats.liveblog_dups += 1;
        return true;
    }

    // Only apply fuzzy matching within a 72-hour rolling window
    if diff_secs > 72 * 3600 {
        return false;
    }

    // Stage 4: 64-bit SimHash near-duplicate (Hamming distance <= 6)
    if cand.tokens.len() >= 4 && seen.tokens.len() >= 4 {
        let hamming = (cand.simhash ^ seen.simhash).count_ones();
        if hamming <= 6 {
            stats.simhash_dups += 1;
            return true;
        }
    }

    // Stage 5: Hybrid lexical similarity (Jaccard + Overlap/Containment + Bigram Dice)
    let (inter, jac) = jaccard(&cand.tokens, &seen.tokens);
    let (_, min_len, ov) = overlap_coeff(&cand.tokens, &seen.tokens);
    if (min_len >= 3 && jac >= 0.45) || (min_len >= 4 && ov >= 0.72 && inter >= 3) {
        stats.similarity_dups += 1;
        return true;
    }

    if cand.bigrams.len() >= 3 && seen.bigrams.len() >= 3 && dice_u64(&cand.bigrams, &seen.bigrams) >= 0.42 {
        stats.similarity_dups += 1;
        return true;
    }

    // Stage 6: Event numeric-signature collision (e.g., "Rs 1,500 cr order" rewritten by 5 outlets)
    if diff_secs <= 48 * 3600
        && cand.category == seen.category
        && HIGH_SIGNAL_EVENT_CATS.contains(&cand.category.as_str())
        && !cand.numeric_sigs.is_empty()
        && !seen.numeric_sigs.is_empty()
    {
        let shared_num = cand.numeric_sigs.intersection(&seen.numeric_sigs).next().is_some();
        if shared_num && (inter >= 2 || (min_len >= 2 && ov >= 0.25)) {
            stats.numeric_event_dups += 1;
            return true;
        }
    }

    false
}

fn check_global_dup(cand: &IndexedArticle, seen: &IndexedArticle, stats: &mut DedupStats) -> bool {
    let diff_secs = (cand.published_epoch - seen.published_epoch).abs();
    if diff_secs > 48 * 3600 {
        return false;
    }

    // Never drop distinct official exchange filings via global fuzzy match
    if is_official_source(&cand.source) && is_official_source(&seen.source) {
        return false;
    }

    // Global market-wrap throttle (at most 1 generic wrap per day across all feeds)
    if cand.is_market_wrap && seen.is_market_wrap && cand.date_key == seen.date_key {
        stats.market_wrap_dups += 1;
        return true;
    }

    // Cross-bucket exact normalized title fingerprint
    if cand.exact_fp == seen.exact_fp && cand.global_tokens.len() >= 4 {
        stats.cross_bucket_dups += 1;
        return true;
    }

    // Cross-bucket SimHash (tight threshold: Hamming <= 4)
    if cand.global_tokens.len() >= 5 && seen.global_tokens.len() >= 5 {
        let hamming = (cand.global_simhash ^ seen.global_simhash).count_ones();
        if hamming <= 4 {
            stats.cross_bucket_dups += 1;
            return true;
        }
    }

    // Cross-bucket strict lexical match (catches ET "TCS" vs Google News "MARKET")
    let (inter, jac) = jaccard(&cand.global_tokens, &seen.global_tokens);
    let (_, min_len, ov) = overlap_coeff(&cand.global_tokens, &seen.global_tokens);
    if inter >= 5 && (jac >= 0.62 || (min_len >= 5 && ov >= 0.80)) {
        stats.cross_bucket_dups += 1;
        return true;
    }

    false
}

/// Runs 6-stage semantic deduplication across existing recent DB rows and the current batch.
/// Returns `(unique_articles, stats)`.
pub fn deduplicate_batch(
    candidates: Vec<(NewArticle, i32)>,
    existing: &[ExistingArticleRef],
) -> (Vec<NewArticle>, DedupStats) {
    let mut stats = DedupStats::default();
    let mut seen_urls: HashSet<String> = HashSet::with_capacity(existing.len() + candidates.len());
    let mut seen_by_entity: HashMap<String, Vec<IndexedArticle>> = HashMap::new();
    let mut seen_global: Vec<IndexedArticle> = Vec::with_capacity(existing.len() + candidates.len());

    // Index recent persisted articles
    for art in existing {
        let preserve_frag = art.source.eq_ignore_ascii_case("NSE Corporate Action");
        seen_urls.insert(canonicalize_url(&art.url, preserve_frag));
        let idx = IndexedArticle::from_fields(
            &art.title,
            art.summary.as_deref(),
            art.symbol.as_deref(),
            &art.source,
            &art.category,
            &art.published_at,
        );
        let bucket = entity_bucket(art.isin.as_deref(), art.symbol.as_deref());
        seen_by_entity.entry(bucket).or_default().push(idx.clone());
        seen_global.push(idx);
    }

    // Sort candidates so authoritative, entity-tagged, high-signal sources win collisions
    let mut ranked: Vec<(i32, NewArticle)> = candidates
        .into_iter()
        .map(|(art, q_score)| (winner_rank(&art, q_score), art))
        .collect();
    ranked.sort_by_key(|(rank, _)| std::cmp::Reverse(*rank));

    let mut unique = Vec::with_capacity(ranked.len());

    for (_, mut cand) in ranked {
        let preserve_frag = cand.source.eq_ignore_ascii_case("NSE Corporate Action");
        let canon_url = canonicalize_url(&cand.url, preserve_frag);
        cand.url = canon_url.clone();

        // Stage 1: Canonical URL match
        if !seen_urls.insert(canon_url) {
            stats.url_dups += 1;
            continue;
        }

        let idx = IndexedArticle::from_fields(
            &cand.title,
            cand.summary.as_deref(),
            cand.symbol.as_deref(),
            &cand.source,
            &cand.category,
            &cand.published_at,
        );
        let bucket = entity_bucket(cand.isin.as_deref(), cand.symbol.as_deref());

        // Stages 2-6a: Same-entity (ISIN or Symbol or MARKET) checks
        let entity_dup = seen_by_entity
            .get(&bucket)
            .map(|entries| entries.iter().any(|seen| check_same_bucket_dup(&idx, seen, &mut stats)))
            .unwrap_or(false);
        if entity_dup {
            continue;
        }

        // Stage 6b: Cross-bucket global check (catches symbol-vs-MARKET duplicates)
        if seen_global
            .iter()
            .any(|seen| check_global_dup(&idx, seen, &mut stats))
        {
            continue;
        }

        seen_by_entity.entry(bucket).or_default().push(idx.clone());
        seen_global.push(idx);
        unique.push(cand);
    }

    (unique, stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_cand(
        url: &str,
        sym: Option<&str>,
        isin: Option<&str>,
        source: &str,
        cat: &str,
        title: &str,
        pub_at: &str,
    ) -> (NewArticle, i32) {
        (
            NewArticle {
                url: url.to_string(),
                symbol: sym.map(str::to_string),
                isin: isin.map(str::to_string),
                bse_code: None,
                source: source.to_string(),
                category: cat.to_string(),
                importance: "important".to_string(),
                title: title.to_string(),
                summary: None,
                published_at: pub_at.to_string(),
                fetched_at: pub_at.to_string(),
            },
            60,
        )
    }

    #[test]
    fn test_canonicalize_url_strips_tracking_and_amp() {
        assert_eq!(
            canonicalize_url(
                "https://www.Moneycontrol.com/news/business/tcs-q3/amp/?utm_source=rss&fbclid=abc#top",
                false
            ),
            "https://moneycontrol.com/news/business/tcs-q3"
        );
        assert_eq!(
            canonicalize_url(
                "https://www.nseindia.com/companies-listing/corporate-filings-actions#TCS-23-Dec-2026-Div",
                true
            ),
            "https://nseindia.com/companies-listing/corporate-filings-actions#TCS-23-Dec-2026-Div"
        );
    }

    #[test]
    fn test_numeric_and_synonym_rewrite_dedup() {
        let batch = vec![
            mk_cand(
                "https://economictimes.com/tcs-uk-order",
                Some("TCS"),
                Some("INE467B01029"),
                "Economic Times",
                "deal",
                "TCS bags Rs 1,500 crore order from UK bank",
                "2026-12-25T05:00:00Z",
            ),
            mk_cand(
                "https://moneycontrol.com/tcs-europe-contract",
                Some("TCS"),
                Some("INE467B01029"),
                "Moneycontrol",
                "deal",
                "Tata Consultancy Services wins ₹1,500 cr contract in Britain",
                "2026-12-25T06:00:00Z",
            ),
        ];

        let (out, stats) = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].source, "Economic Times");
        assert!(stats.total_dropped() == 1);
    }

    #[test]
    fn test_cross_bucket_dedup_prefers_symbol_tagged_story() {
        let batch = vec![
            mk_cand(
                "https://news.google.com/rss/1",
                None,
                None,
                "Google News",
                "earnings",
                "Infosys posts Q3 net profit growth of 12 percent beating street estimates",
                "2026-12-25T05:10:00Z",
            ),
            mk_cand(
                "https://business-standard.com/infy-q3",
                Some("INFY"),
                Some("INE009A01021"),
                "Business Standard",
                "earnings",
                "Infosys posts Q3 net profit growth of 12% beating street estimates",
                "2026-12-25T05:00:00Z",
            ),
        ];

        let (out, stats) = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].symbol.as_deref(), Some("INFY"));
        assert_eq!(stats.cross_bucket_dups, 1);
    }

    #[test]
    fn test_distinct_official_nse_filings_preserved() {
        let batch = vec![
            mk_cand(
                "https://nsearchives.nseindia.com/corporate/TCS_div1.pdf",
                Some("TCS"),
                Some("INE467B01029"),
                "NSE",
                "dividend",
                "Tata Consultancy Services Limited: Interim Dividend Rs 10",
                "2026-12-25T05:00:00Z",
            ),
            mk_cand(
                "https://nsearchives.nseindia.com/corporate/TCS_div2.pdf",
                Some("TCS"),
                Some("INE467B01029"),
                "NSE",
                "dividend",
                "Tata Consultancy Services Limited: Special Dividend Rs 60",
                "2026-12-25T05:05:00Z",
            ),
        ];

        let (out, _stats) = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn test_url_tracking_param_duplicate_blocked() {
        let batch = vec![
            mk_cand(
                "https://www.livemint.com/companies/news/abc-123?utm_source=rss&utm_medium=feed",
                Some("ABC"),
                None,
                "Livemint",
                "deal",
                "ABC secures Rs 500 crore highway contract in Maharashtra",
                "2026-12-25T05:00:00Z",
            ),
            mk_cand(
                "https://livemint.com/companies/news/abc-123/?fbclid=xyz",
                Some("ABC"),
                None,
                "Livemint",
                "deal",
                "ABC secures Rs 500 crore highway contract in Maharashtra",
                "2026-12-25T05:01:00Z",
            ),
        ];

        let (out, stats) = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 1);
        assert_eq!(stats.url_dups, 1);
    }
}
