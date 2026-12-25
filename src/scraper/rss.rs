use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::OnceLock;
use std::time::Duration;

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

struct FeedConfig {
    url: &'static str,
    source: &'static str,
}

#[derive(Debug, Default, Clone)]
pub struct RssFilterStats {
    pub raw_entries: usize,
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
        url: "https://www.financialexpress.com/market/feed/",
        source: "Financial Express",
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
];

fn html_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"<[^>]+>").expect("valid html tag regex"))
}

fn ticker_token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b[A-Z0-9]{3,14}\b").expect("valid ticker token regex"))
}

fn publisher_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\s+-\s+[^-]+$").expect("valid publisher suffix regex"))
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
            ("STATE BANK OF INDIA", "SBIN"), ("SBI", "SBIN"), ("SBIN", "SBIN"),
            ("INFOSYS", "INFY"), ("INFY", "INFY"),
            ("TATA CONSULTANCY SERVICES", "TCS"), ("TCS", "TCS"),
            ("RELIANCE INDUSTRIES", "RELIANCE"), ("RELIANCE", "RELIANCE"), ("RIL", "RELIANCE"),
            ("TATA MOTORS", "TATAMOTORS"),
            ("HDFC BANK", "HDFCBANK"),
            ("ICICI BANK", "ICICIBANK"),
            ("BHARTI AIRTEL", "BHARTIARTL"), ("AIRTEL", "BHARTIARTL"),
            ("LARSEN & TOUBRO", "LT"), ("L&T", "LT"),
            ("ITC LIMITED", "ITC"), ("ITC", "ITC"),
            ("KOTAK MAHINDRA BANK", "KOTAKBANK"), ("KOTAK BANK", "KOTAKBANK"),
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
    let tokens: HashSet<&str> = ticker_token_re()
        .find_iter(&upper)
        .map(|m| m.as_str())
        .collect();

    // 1. Exact ticker match against collated FYERS NSE+BSE symbols
    let mut exact: Vec<&str> = tokens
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

    // 2. Single-token brand/alias match
    for token in &tokens {
        if let Some(sym) = builtin_aliases().get(token) {
            return Some((*sym).to_string());
        }
        if let Some(sym) = index.lookup_by_name(token) {
            return Some(sym.clone());
        }
    }

    // 3. Multi-word company name substring match
    for (alias, sym) in builtin_aliases() {
        if alias.len() >= 6 && upper.contains(alias) {
            return Some((*sym).to_string());
        }
    }
    for (clean_name, sym) in index.names_iter() {
        if clean_name.len() >= 6 && upper.contains(clean_name.as_str()) {
            return Some(sym.clone());
        }
    }

    None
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

    pub async fn fetch_all(&self, index: &SymbolIndex) -> (Vec<(NewArticle, i32)>, RssFilterStats) {
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let mut articles = Vec::new();
        let mut total_stats = RssFilterStats::default();

        for feed in RSS_FEEDS {
            match self.fetch_feed(feed, index, &fetched_at).await {
                Ok((items, st)) => {
                    total_stats.raw_entries += st.raw_entries;
                    total_stats.accepted += st.accepted;
                    total_stats.rejected_spam += st.rejected_spam;
                    total_stats.rejected_low_signal += st.rejected_low_signal;
                    articles.extend(items);
                }
                Err(err) => {
                    warn!(url = feed.url, source = feed.source, error = %err, "rss feed scrape failed");
                }
            }
        }

        info!(
            raw = total_stats.raw_entries,
            accepted = total_stats.accepted,
            rejected_spam = total_stats.rejected_spam,
            rejected_low_signal = total_stats.rejected_low_signal,
            "rss feeds scraped and quality-filtered"
        );
        (articles, total_stats)
    }

    async fn fetch_feed(
        &self,
        feed_cfg: &FeedConfig,
        index: &SymbolIndex,
        fetched_at: &str,
    ) -> anyhow::Result<(Vec<(NewArticle, i32)>, RssFilterStats)> {
        let resp = self.client.get(feed_cfg.url).send().await?;
        if !resp.status().is_success() {
            return Ok((Vec::new(), RssFilterStats::default()));
        }

        let bytes = resp.bytes().await?;
        let parsed = feed_rs::parser::parse(Cursor::new(bytes))?;
        let mut out = Vec::new();
        let mut stats = RssFilterStats::default();

        for entry in parsed.entries {
            stats.raw_entries += 1;

            let Some(title_text) = entry.title.map(|t| t.content) else { continue };
            let decoded_title = html_escape::decode_html_entities(&title_text).trim().to_string();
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

            let publisher = entry
                .source
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| feed_cfg.source.to_string());

            let clean_title = if feed_cfg.source == "Google News" {
                publisher_suffix_re().replace(&decoded_title, "").trim().to_string()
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

            let symbol = find_symbol(&search_text, index);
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
                .map(|dt| dt.with_timezone(&Utc).format("%Y-%m-%dT%H:%M:%SZ").to_string())
                .unwrap_or_else(|| fetched_at.to_string());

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
