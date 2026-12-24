use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::OnceLock;
use std::time::Duration;

use chrono::Utc;
use regex::Regex;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT};
use reqwest::Client;
use tracing::{info, warn};

use crate::config::Config;
use crate::models::{truncate_chars, NewArticle};

struct FeedConfig {
    url: &'static str,
    source: &'static str,
}

/// High-signal Indian financial RSS feeds ported directly from FintrophyNewsscraper.
const RSS_FEEDS: &[FeedConfig] = &[
    FeedConfig {
        url: "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=en-IN&gl=IN&ceid=IN:en",
        source: "Google News",
    },
    FeedConfig {
        url: "https://news.google.com/rss/search?q=NSE+OR+BSE+stocks+earnings+OR+dividend+OR+SEBI+OR+merger+OR+acquisition&hl=en-IN&gl=IN&ceid=IN:en",
        source: "Google News",
    },
    FeedConfig {
        url: "https://news.google.com/rss/search?q=NSE+SME+OR+BSE+SME+OR+block+deal+OR+order+win+OR+contract+award&hl=en-IN&gl=IN&ceid=IN:en",
        source: "Google News",
    },
    FeedConfig {
        url: "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
        source: "Economic Times",
    },
    FeedConfig {
        url: "https://economictimes.indiatimes.com/news/company/corporate-trends/rssfeeds/2143429.cms",
        source: "Economic Times",
    },
    FeedConfig {
        url: "https://www.moneycontrol.com/rss/business.xml",
        source: "Moneycontrol",
    },
    FeedConfig {
        url: "https://www.moneycontrol.com/rss/results.xml",
        source: "Moneycontrol",
    },
    FeedConfig {
        url: "https://www.livemint.com/rss/companies",
        source: "Livemint",
    },
    FeedConfig {
        url: "https://www.livemint.com/rss/markets",
        source: "Livemint",
    },
    FeedConfig {
        url: "https://www.financialexpress.com/market/feed/",
        source: "Financial Express",
    },
    FeedConfig {
        url: "https://www.business-standard.com/rss/companies-101.rss",
        source: "Business Standard",
    },
];

const DISALLOWED_SOURCES: &[&str] = &[
    "alice blue", "kalkine media", "kalkine india", "kalkine", "goodreturns", "good returns",
    "dhanam online", "equitypandit", "bizzbuzz", "insider monkey",
    "investorgain", "facebook", "youtube", "twitter", "x.com", "linkedin",
    "reddit", "quora", "liquide blog", "liquide", "cardekho", "team-bhp", "bikewale",
    "carwale", "bikeadvice", "ign", "carnewschina", "mezha", "9to5google", "securityweek",
    "cybernews", "prop news time", "multibagg ai", "capital fm africa", "the newsman of india",
];

const NOISE_KEYWORDS: &[&str] = &[
    "astrology", "horoscope", "rashi", "rashifal", "zodiac", "tarot",
    "jackpot share", "jackpot stock", "multibagger next week", "target price prediction 2030",
    "target price prediction 2040", "top 5 penny stocks", "cryptocurrency price prediction",
    "bitcoin to hit", "meme coin", "best crypto", "guaranteed profit", "lucky numbers",
    "clerk", "prelims", "admit card", "exam result", "syllabus", "recruitment", "hall ticket",
    "stocks to buy", "trade spotlight", "upcoming dividend stocks", "shares to watch",
    "top 35 stocks", "top 10 stocks", "stocks in focus today", "hot stocks to buy",
];

const AMBIGUOUS_TICKERS: &[&str] = &[
    "FOR", "ARE", "ALL", "NEW", "NOW", "AND", "CAN", "ONE", "TOP", "NET", "SET", "BIG", "BUY",
];

fn html_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"<[^>]+>").expect("valid html tag regex"))
}

fn ticker_token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b[A-Z0-9]{3,14}\b").expect("valid ticker token regex"))
}

fn company_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(limited|ltd|industries|india|corporation|corp|enterprises|co)\b\.?")
            .expect("valid company suffix regex")
    })
}

fn publisher_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\s+-\s+[^-]+$").expect("valid publisher suffix regex"))
}

pub fn is_spam_or_noise(text: &str) -> bool {
    let lower = text.to_lowercase();
    NOISE_KEYWORDS.iter().any(|k| lower.contains(k))
}

fn is_disallowed_source(publisher: &str) -> bool {
    let lower = publisher.to_lowercase();
    DISALLOWED_SOURCES.iter().any(|bad| lower.contains(bad))
}

fn is_clickbait_price_check(headline: &str) -> bool {
    let lower = headline.to_lowercase();
    lower.contains("share price today")
        && lower.contains("chart")
        && !["profit", "result", "dividend", "order", "deal"]
            .iter()
            .any(|k| lower.contains(k))
}

fn clean_html_summary(raw: &str) -> String {
    let stripped = html_tag_re().replace_all(raw, " ");
    let decoded = html_escape::decode_html_entities(&stripped);
    let collapsed = decoded.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars(&collapsed, 500)
}

#[derive(Default)]
struct SymbolMatcher {
    all_symbols: HashSet<String>,
    name_to_symbol: HashMap<String, String>,
}

impl SymbolMatcher {
    fn from_defaults_and_csv(csv_path: Option<&str>) -> Self {
        let mut matcher = Self::default();

        // High-frequency NSE large-cap aliases so matching works even without an external CSV
        let builtin: &[(&str, &[&str])] = &[
            ("SBIN", &["STATE BANK OF INDIA", "SBI", "SBIN"]),
            ("INFY", &["INFOSYS", "INFY"]),
            ("TCS", &["TATA CONSULTANCY SERVICES", "TCS"]),
            ("RELIANCE", &["RELIANCE INDUSTRIES", "RELIANCE", "RIL"]),
            ("TATAMOTORS", &["TATA MOTORS"]),
            ("HDFCBANK", &["HDFC BANK"]),
            ("ICICIBANK", &["ICICI BANK"]),
            ("BHARTIARTL", &["BHARTI AIRTEL", "AIRTEL"]),
            ("LT", &["LARSEN & TOUBRO", "L&T"]),
            ("360ONE", &["360 ONE WAM", "360 ONE", "360ONE"]),
            ("ITC", &["ITC LIMITED", "ITC"]),
            ("KOTAKBANK", &["KOTAK MAHINDRA BANK", "KOTAK BANK"]),
            ("AXISBANK", &["AXIS BANK"]),
            ("CANBK", &["CANARA BANK"]),
            ("WONDERLA", &["WONDERLA HOLIDAYS", "WONDERLA"]),
            ("DECCANTRAN", &["DECCAN TRANSCON LEASING", "DECCAN TRANSCON", "DECCANTRAN"]),
        ];

        for (sym, aliases) in builtin {
            matcher.all_symbols.insert((*sym).to_string());
            for alias in *aliases {
                matcher
                    .name_to_symbol
                    .insert((*alias).to_string(), (*sym).to_string());
            }
        }

        if let Some(path) = csv_path {
            match std::fs::read_to_string(path) {
                Ok(content) => {
                    let loaded = matcher.load_bse_equity_csv(&content);
                    info!(path = path, symbols = loaded, "loaded symbol universe CSV");
                }
                Err(err) => {
                    warn!(path = path, error = %err, "failed to read SYMBOLS_CSV_PATH; using built-in aliases only");
                }
            }
        }

        matcher
    }

    fn load_bse_equity_csv(&mut self, csv_content: &str) -> usize {
        let mut lines = csv_content.lines();
        let Some(header_line) = lines.next() else {
            return 0;
        };

        let headers: Vec<String> = split_csv_row(header_line)
            .into_iter()
            .map(|h| h.trim().to_lowercase())
            .collect();

        let sym_idx = headers.iter().position(|h| h == "security id" || h == "symbol");
        let name_idx = headers
            .iter()
            .position(|h| h == "issuer name" || h == "name" || h == "name of company");

        let Some(sym_idx) = sym_idx else {
            return 0;
        };

        let mut added = 0usize;
        for line in lines {
            if line.trim().is_empty() {
                continue;
            }
            let cols = split_csv_row(line);
            let Some(raw_sym) = cols.get(sym_idx) else {
                continue;
            };
            let sym = raw_sym.trim().to_uppercase();
            if sym.is_empty() || sym == "NAN" {
                continue;
            }
            self.all_symbols.insert(sym.clone());
            added += 1;

            if let Some(ni) = name_idx {
                if let Some(raw_name) = cols.get(ni) {
                    let cleaned = company_suffix_re()
                        .replace_all(raw_name.trim(), "")
                        .trim()
                        .to_uppercase();
                    if cleaned.len() >= 3 {
                        self.name_to_symbol.entry(cleaned).or_insert(sym);
                    }
                }
            }
        }

        added
    }

    fn find_symbol(&self, text: &str) -> Option<String> {
        let upper = text.to_uppercase();
        let tokens: HashSet<&str> = ticker_token_re()
            .find_iter(&upper)
            .map(|m| m.as_str())
            .collect();

        // 1. Exact ticker match (preferring longer non-ambiguous tickers)
        let mut exact_matches: Vec<&str> = tokens
            .iter()
            .copied()
            .filter(|t| self.all_symbols.contains(*t) && !AMBIGUOUS_TICKERS.contains(t))
            .collect();
        if !exact_matches.is_empty() {
            exact_matches.sort_by_key(|t| std::cmp::Reverse(t.len()));
            return Some(exact_matches[0].to_string());
        }

        // 2. Single-token brand/alias match
        for token in &tokens {
            if let Some(sym) = self.name_to_symbol.get(*token) {
                return Some(sym.clone());
            }
        }

        // 3. Multi-word company name substring match
        for (clean_name, sym) in &self.name_to_symbol {
            if clean_name.len() >= 6 && upper.contains(clean_name) {
                return Some(sym.clone());
            }
        }

        None
    }
}

fn split_csv_row(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;

    for ch in line.chars() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                fields.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    fields.push(cur.trim().to_string());
    fields
}

pub struct RssScraper {
    client: Client,
    matcher: SymbolMatcher,
}

impl RssScraper {
    pub fn new(cfg: &Config) -> anyhow::Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/rss+xml, application/xml, text/xml, */*"),
        );

        let client = Client::builder()
            .user_agent(&cfg.user_agent)
            .default_headers(headers)
            .timeout(Duration::from_secs(cfg.http_timeout_secs.min(15)))
            .build()?;

        let matcher = SymbolMatcher::from_defaults_and_csv(cfg.symbols_csv_path.as_deref());

        Ok(Self { client, matcher })
    }

    pub async fn fetch_all(&self) -> Vec<NewArticle> {
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let mut articles = Vec::new();

        for feed in RSS_FEEDS {
            match self.fetch_feed(feed, &fetched_at).await {
                Ok(items) => articles.extend(items),
                Err(err) => {
                    warn!(url = feed.url, source = feed.source, error = %err, "rss feed scrape failed");
                }
            }
        }

        info!(count = articles.len(), "rss feeds scraped");
        articles
    }

    async fn fetch_feed(&self, feed_cfg: &FeedConfig, fetched_at: &str) -> anyhow::Result<Vec<NewArticle>> {
        let resp = self.client.get(feed_cfg.url).send().await?;
        if !resp.status().is_success() {
            return Ok(Vec::new());
        }

        let bytes = resp.bytes().await?;
        let parsed = feed_rs::parser::parse(Cursor::new(bytes))?;
        let mut out = Vec::new();

        for entry in parsed.entries {
            let Some(title_text) = entry.title.map(|t| t.content) else {
                continue;
            };
            let decoded_title = html_escape::decode_html_entities(&title_text)
                .trim()
                .to_string();
            if decoded_title.is_empty() {
                continue;
            }

            let Some(url) = entry
                .links
                .into_iter()
                .map(|l| l.href.trim().to_string())
                .find(|u| !u.is_empty())
            else {
                continue;
            };

            if is_spam_or_noise(&decoded_title) || is_clickbait_price_check(&decoded_title) {
                continue;
            }

            let publisher = entry
                .source
                .and_then(|s| s.title.map(|t| t.content.trim().to_string()))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| feed_cfg.source.to_string());

            if is_disallowed_source(&publisher) {
                continue;
            }

            let clean_title = if feed_cfg.source == "Google News" {
                let stripped = publisher_suffix_re().replace(&decoded_title, "");
                stripped.trim().to_string()
            } else {
                decoded_title
            };

            let summary = entry
                .summary
                .map(|s| clean_html_summary(&s.content))
                .filter(|s| !s.is_empty());

            let search_text = match &summary {
                Some(s) => format!("{clean_title} {s}"),
                None => clean_title.clone(),
            };
            let symbol = self.matcher.find_symbol(&search_text);

            let published_at = entry
                .published
                .or(entry.updated)
                .map(|dt| dt.with_timezone(&Utc).format("%Y-%m-%dT%H:%M:%SZ").to_string())
                .unwrap_or_else(|| fetched_at.to_string());

            out.push(NewArticle {
                url,
                symbol,
                source: publisher,
                title: clean_title,
                summary,
                published_at,
                fetched_at: fetched_at.to_string(),
            });
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filters_spam_and_disallowed_sources() {
        assert!(is_spam_or_noise("Top 5 penny stocks to buy for jackpot share"));
        assert!(!is_spam_or_noise("TCS Q3 net profit rises 12% YoY"));
        assert!(is_disallowed_source("Kalkine India"));
        assert!(!is_disallowed_source("Economic Times"));
        assert!(is_clickbait_price_check("TCS share price today live chart"));
        assert!(!is_clickbait_price_check("TCS share price today after Q3 profit jump chart"));
    }

    #[test]
    fn test_symbol_matcher_and_html_cleaning() {
        let matcher = SymbolMatcher::from_defaults_and_csv(None);
        assert_eq!(
            matcher.find_symbol("Infosys wins $2B cloud deal"),
            Some("INFY".to_string())
        );
        assert_eq!(
            matcher.find_symbol("RBI holds repo rate steady amid inflation"),
            None
        );
        assert_eq!(
            clean_html_summary("<p>Profit <b>jumps</b> &amp; rises</p>"),
            "Profit jumps & rises"
        );
    }
}
