use std::collections::HashMap;
use std::io::Cursor;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use chrono::Utc;
use regex::Regex;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT};
use reqwest::Client;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::models::{truncate_chars, NewArticle};
use crate::scraper::classify::classify;
use crate::scraper::dedup::canonicalize_url;
use crate::scraper::quality::{evaluate_article, QualityVerdict};
use crate::scraper::symbols::SymbolIndex;

struct FeedConfig<'a> {
    url: &'a str,
    source: &'static str,
}

#[derive(Debug, Default, Clone)]
pub struct RssFilterStats {
    pub feeds_total: usize,
    pub raw_entries: usize,
    pub matched: usize,
    pub mismatched: usize,
    pub stale: usize,
    pub failed: usize,
    pub accepted: usize,
    pub rejected_spam: usize,
    pub rejected_low_signal: usize,
}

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
        url: "https://www.livemint.com/rss/industry",
        source: "Livemint",
    },
    FeedConfig {
        url: "https://economictimes.indiatimes.com/rssfeeds/13352306.cms",
        source: "Economic Times",
    },
    FeedConfig {
        url: "https://www.moneycontrol.com/rss/MCtopnews.xml",
        source: "Moneycontrol",
    },
    FeedConfig {
        url: "https://www.moneycontrol.com/rss/marketreports.xml",
        source: "Moneycontrol",
    },
    FeedConfig {
        url: "https://www.business-standard.com/rss/companies-101.rss",
        source: "Business Standard",
    },
    FeedConfig {
        url: "https://www.business-standard.com/rss/markets-106.rss",
        source: "Business Standard",
    },
    FeedConfig {
        url: "https://economictimes.indiatimes.com/markets/stocks/earnings/rssfeeds/2146843.cms",
        source: "Economic Times",
    },
    FeedConfig {
        url: "https://news.google.com/rss/search?q=NSE+OR+BSE+(promoter+stake+OR+bulk+deal+OR+credit+rating+OR+CRISIL+OR+ICRA+OR+CARE+OR+buyback+OR+rights+issue)&hl=en-IN&gl=IN&ceid=IN:en",
        source: "Google News",
    },
    FeedConfig {
        url: "https://news.google.com/rss/search?q=NSE+OR+BSE+(capex+OR+guidance+OR+demerger+OR+NCLT+OR+SEBI+order+OR+tax+notice+OR+resignation)&hl=en-IN&gl=IN&ceid=IN:en",
        source: "Google News",
    },
];

const AMBIGUOUS_TICKERS: &[&str] = &[
    "FOR", "ARE", "ALL", "NEW", "NOW", "AND", "CAN", "ONE", "TOP", "NET", "SET", "BIG", "BUY",
    "ADD", "NSE", "INDIA", "OIL", "GOLD", "BANK", "MARKET", "STOCK", "NEWS", "SHARES",
    "AFFORDABLE", "DOLLAR", "RETAIL", "CELEBRITY", "GLOBAL", "CAPITAL", "POWER", "ENERGY",
    "FUTURE", "HEALTH", "STEEL", "WATER", "SOLAR", "HOME", "FIRST", "PRIME", "SMART", "FOCUS",
    "VALUE", "GROWTH", "PROFIT", "CREDIT", "EXPRESS", "METRO", "TREND", "STYLE", "MEDIA",
    "DIGITAL", "TECH", "AUTO", "LIFE", "CARE", "BEST", "FINE", "STAR", "SILVER", "SUGAR",
    "FOOD", "AGRO", "BUILD", "INFRA", "LAND", "CITY", "PORT", "SHIP", "ROAD", "RAIL", "TIME",
    "TODAY", "WEEK", "YEAR", "NEXT", "OPEN", "LIVE", "FAST", "SAFE", "EASY", "HIGH", "LOW",
    "MORE", "MOST", "REAL", "TRUE", "PURE", "FREE", "FULL", "FAIR", "GOOD", "WEST", "EAST",
    "NORTH", "SOUTH", "UNION", "UNITED", "CENTRAL", "NATIONAL", "INDIAN", "ASIAN", "WORLD",
    "ROYAL", "CROWN", "EMPIRE", "MASTER", "LEADER", "WONDER", "MAGIC", "DREAM", "HOPE", "PRIDE",
    "TRUST", "FAITH", "PEACE", "LIGHT", "BRIGHT", "CLEAR", "FRESH", "CLEAN", "GREEN", "BLUE",
    "BLACK", "WHITE", "ORANGE",
];

fn html_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"<[^>]+>").expect("valid html tag regex"))
}

fn ticker_token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b[A-Z0-9]{3,14}\b").expect("valid ticker token regex"))
}

fn clean_html_summary(raw: &str) -> String {
    let stripped = html_tag_re().replace_all(raw, " ");
    let decoded = html_escape::decode_html_entities(&stripped);
    let collapsed = decoded.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars(&collapsed, 500)
}

fn builtin_aliases() -> &'static HashMap<&'static str, &'static str> {
    static MAP: OnceLock<HashMap<&'static str, &'static str>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m = HashMap::new();
        for (alias, sym) in [
            ("STATE BANK OF INDIA", "SBIN"),
            ("SBI", "SBIN"),
            ("SBIN", "SBIN"),
            ("INFOSYS", "INFY"),
            ("INFY", "INFY"),
            ("TATA CONSULTANCY SERVICES", "TCS"),
            ("TCS", "TCS"),
            ("RELIANCE INDUSTRIES", "RELIANCE"),
            ("RELIANCE", "RELIANCE"),
            ("RIL", "RELIANCE"),
            ("TATA MOTORS", "TATAMOTORS"),
            ("HDFC BANK", "HDFCBANK"),
            ("ICICI BANK", "ICICIBANK"),
            ("BHARTI AIRTEL", "BHARTIARTL"),
            ("AIRTEL", "BHARTIARTL"),
            ("LARSEN & TOUBRO", "LT"),
            ("L&T", "LT"),
            ("ITC LIMITED", "ITC"),
            ("ITC", "ITC"),
            ("KOTAK MAHINDRA BANK", "KOTAKBANK"),
            ("KOTAK BANK", "KOTAKBANK"),
            ("AXIS BANK", "AXISBANK"),
            ("CANARA BANK", "CANBK"),
        ] {
            m.insert(alias, sym);
        }
        m
    })
}

fn find_symbol(text: &str, index: &SymbolIndex) -> Option<String> {
    let upper = text.to_uppercase();
    // Exact ticker matches must already be uppercase in the original text so plain
    // lowercase English words (e.g. "affordable", "dollar", "retail") never collide
    // with NSE ticker symbols.
    let raw_upper_tokens: Vec<&str> = ticker_token_re()
        .find_iter(text)
        .map(|m| m.as_str())
        .collect();
    let upper_tokens: Vec<&str> = ticker_token_re()
        .find_iter(&upper)
        .map(|m| m.as_str())
        .collect();

    // Prefer a full company name over a ticker that is also a common word.
    if let Some((_, sym)) = index
        .names_iter()
        .filter(|(name, _)| name.contains(' ') && upper.contains(name.as_str()))
        .max_by_key(|(name, _)| name.len())
    {
        return Some(sym.clone());
    }
    // 1. Exact ticker match against collated FYERS NSE+BSE symbols (must be uppercase in source text)
    let mut exact: Vec<&str> = raw_upper_tokens
        .iter()
        .copied()
        .filter(|t| {
            !AMBIGUOUS_TICKERS.contains(t)
                && (index.contains_symbol(t) || builtin_aliases().contains_key(t))
        })
        .collect();
    if !exact.is_empty() {
        exact.sort_by_key(|t| std::cmp::Reverse(t.len()));
        let chosen = exact[0];
        return Some(
            builtin_aliases()
                .get(chosen)
                .map(|s| (*s).to_string())
                .unwrap_or_else(|| chosen.to_string()),
        );
    }

    // 2. Single-token brand/alias match (builtin aliases allow mixed case like "Infosys")
    for token in &upper_tokens {
        if let Some(sym) = builtin_aliases().get(token) {
            return Some((*sym).to_string());
        }
    }
    for token in &raw_upper_tokens {
        if !AMBIGUOUS_TICKERS.contains(token) {
            if let Some(sym) = index.lookup_by_name(token) {
                return Some(sym.clone());
            }
        }
    }

    // 3. Multi-word company name substring match
    index
        .names_iter()
        .filter(|(name, _)| name.len() >= 6 && upper.contains(name.as_str()))
        .max_by_key(|(name, _)| name.len())
        .map(|(_, sym)| sym.clone())
}

pub struct RssScraper {
    client: Client,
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

        Ok(Self { client })
    }

    pub async fn fetch_all(
        &self,
        index: &SymbolIndex,
        offset: usize,
        queries: usize,
    ) -> (Vec<(NewArticle, i32)>, RssFilterStats, usize) {
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let mut articles = Vec::new();
        let mut total_stats = RssFilterStats::default();

        let companies = &index.company_searches;
        let count = queries.min(companies.len());
        let mut next = offset;
        info!(
            feeds = RSS_FEEDS.len(),
            company_queries = count,
            offset,
            companies = companies.len(),
            "RSS collection started"
        );
        let mut feeds: Vec<_> = RSS_FEEDS
            .iter()
            .map(|f| (f.url.to_string(), f.source, None))
            .collect();
        for i in 0..count {
            let (symbol, term) = &companies[(offset % companies.len() + i) % companies.len()];
            let mut url = reqwest::Url::parse("https://news.google.com/rss/search").unwrap();
            url.query_pairs_mut()
                .append_pair("q", &format!("{term} when:90d"))
                .append_pair("hl", "en-IN")
                .append_pair("gl", "IN")
                .append_pair("ceid", "IN:en");
            feeds.push((url.to_string(), "Google News", Some(symbol.as_str())));
        }
        for (url, source, company) in feeds {
            let feed = FeedConfig { url: &url, source };
            let started = Instant::now();
            total_stats.feeds_total += 1;
            if company.is_some() {
                tokio::time::sleep(Duration::from_millis(500)).await;
                next = (next % companies.len() + 1) % companies.len();
            }
            match self.fetch_feed(&feed, index, &fetched_at, company).await {
                Ok((items, st)) => {
                    info!(
                        source,
                        ?company,
                        url,
                        raw = st.raw_entries,
                        matched = st.matched,
                        accepted = st.accepted,
                        spam = st.rejected_spam,
                        low_signal = st.rejected_low_signal,
                        mismatched = st.mismatched,
                        stale = st.stale,
                        malformed = st.raw_entries
                            - st.accepted
                            - st.rejected_spam
                            - st.rejected_low_signal
                            - st.mismatched
                            - st.stale,
                        elapsed_ms = started.elapsed().as_millis(),
                        "RSS feed processed"
                    );
                    total_stats.raw_entries += st.raw_entries;
                    total_stats.matched += st.matched;
                    total_stats.accepted += st.accepted;
                    total_stats.rejected_spam += st.rejected_spam;
                    total_stats.rejected_low_signal += st.rejected_low_signal;
                    articles.extend(items);
                }
                Err(err) => {
                    total_stats.failed += 1;
                    warn!(url, source, ?company, error = %err, "RSS feed failed");
                    if company.is_some()
                        && err.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                            e.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
                        })
                    {
                        next = (next + companies.len() - 1) % companies.len();
                        break;
                    }
                }
            }
        }

        info!(
            raw = total_stats.raw_entries,
            matched = total_stats.matched,
            failed = total_stats.failed,
            next,
            accepted = total_stats.accepted,
            rejected_spam = total_stats.rejected_spam,
            rejected_low_signal = total_stats.rejected_low_signal,
            "rss feeds scraped and quality-filtered"
        );
        (articles, total_stats, next)
    }

    async fn fetch_feed(
        &self,
        feed_cfg: &FeedConfig<'_>,
        index: &SymbolIndex,
        fetched_at: &str,
        company: Option<&str>,
    ) -> anyhow::Result<(Vec<(NewArticle, i32)>, RssFilterStats)> {
        let resp = self.client.get(feed_cfg.url).send().await?;
        let resp = resp.error_for_status()?;

        let bytes = resp.bytes().await?;
        let parsed = feed_rs::parser::parse(Cursor::new(bytes))?;
        let mut out = Vec::new();
        let mut stats = RssFilterStats::default();
        let cutoff = (Utc::now() - chrono::Duration::days(90))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();

        for entry in parsed.entries {
            stats.raw_entries += 1;

            let Some(title_text) = entry.title.map(|t| t.content) else {
                continue;
            };
            let decoded_title = html_escape::decode_html_entities(&title_text)
                .trim()
                .to_string();
            if decoded_title.is_empty() {
                continue;
            }

            let Some(raw_url) = entry
                .links
                .into_iter()
                .map(|l| l.href.trim().to_string())
                .find(|u| !u.is_empty())
            else {
                continue;
            };
            let url = canonicalize_url(&raw_url, false);

            let (headline, suffix) = if feed_cfg.source == "Google News" {
                decoded_title
                    .rsplit_once(" - ")
                    .unwrap_or((&decoded_title, ""))
            } else {
                (decoded_title.as_str(), "")
            };
            let clean_title = headline.split_whitespace().collect::<Vec<_>>().join(" ");
            let publisher = entry
                .source
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| (!suffix.is_empty()).then_some(suffix))
                .unwrap_or(feed_cfg.source)
                .trim()
                .to_string();

            let summary = entry
                .summary
                .map(|s| clean_html_summary(&s.content))
                .filter(|s| !s.is_empty() && !s.starts_with(&clean_title));

            let search_text = match &summary {
                Some(s) => format!("{clean_title} {s}"),
                None => clean_title.clone(),
            };

            let mut symbol = find_symbol(&clean_title, index)
                .or_else(|| find_symbol(&search_text, index))
                .map(|sym| index.canonical_symbol(&sym).to_string());
            if let Some(expected) = company {
                let headline = clean_title.to_uppercase();
                let name_matches = index
                    .company_name(expected)
                    .is_some_and(|name| name.len() >= 4 && headline.contains(name));
                let ticker_matches = expected.len() >= 5
                    && ticker_token_re()
                        .find_iter(&headline)
                        .any(|token| token.as_str() == expected);
                if name_matches || ticker_matches {
                    symbol = Some(expected.to_string());
                }
                if symbol.as_deref() != Some(expected) {
                    stats.mismatched += 1;
                    debug!(expected, ?symbol, title = %clean_title, "company search mismatch");
                    continue;
                }
            }
            stats.matched += usize::from(symbol.is_some());
            let (category, importance) = classify(&search_text, &publisher, "general");

            // Multi-factor spam, URL-path, clickbait, and portfolio-signal quality gate
            let quality_score = match evaluate_article(
                &clean_title,
                summary.as_deref(),
                &publisher,
                &url,
                symbol.as_deref(),
                category,
            ) {
                QualityVerdict::Accept { score } => score,
                QualityVerdict::RejectSpam(reason) => {
                    stats.rejected_spam += 1;
                    debug!(reason = reason, source = %publisher, title = %clean_title, "dropped spam article");
                    continue;
                }
                QualityVerdict::RejectLowSignal(score) => {
                    stats.rejected_low_signal += 1;
                    debug!(score = score, source = %publisher, title = %clean_title, "dropped low-signal article");
                    continue;
                }
            };

            let (isin, bse_code) = match symbol.as_deref() {
                Some(sym) => index.lookup_ids(sym),
                None => (None, None),
            };

            let published_at = entry
                .published
                .or(entry.updated)
                .map(|dt| {
                    dt.with_timezone(&Utc)
                        .format("%Y-%m-%dT%H:%M:%SZ")
                        .to_string()
                })
                .unwrap_or_else(|| fetched_at.to_string());
            if company.is_some() && published_at.as_str() < cutoff.as_str() {
                stats.stale += 1;
                debug!(?symbol, %published_at, "company search result outside lookback");
                continue;
            }

            debug!(?symbol, source = %publisher, category, importance, quality_score, %published_at,
                title = %clean_title, "RSS entry accepted");
            stats.accepted += 1;
            out.push((
                NewArticle {
                    url,
                    symbol,
                    isin,
                    bse_code,
                    source: publisher,
                    category: category.to_string(),
                    importance: importance.to_string(),
                    title: clean_title,
                    summary,
                    published_at,
                    fetched_at: fetched_at.to_string(),
                },
                quality_score,
            ));
        }

        Ok((out, stats))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_html_summary() {
        assert_eq!(
            clean_html_summary("<p>Profit <b>jumps</b> &amp; rises</p>"),
            "Profit jumps & rises"
        );
    }
}
