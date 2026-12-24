pub mod nse;
pub mod rss;

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Duration;

use regex::Regex;
use tokio::sync::watch;
use tokio::time::interval;
use tracing::{error, info};

use crate::config::Config;
use crate::db::Database;
use crate::models::{ExistingArticleRef, NewArticle};
use crate::scraper::nse::NseScraper;
use crate::scraper::rss::RssScraper;

const STOP_WORDS: &[&str] = &[
    "in", "the", "a", "an", "on", "for", "at", "by", "with", "is", "are", "of",
    "to", "and", "from", "ltd", "limited", "share", "price", "stock", "shares",
    "today", "live", "updates", "market", "news", "report", "reports", "latest",
    "day", "company", "india", "bse", "nse", "analysts", "maintain", "buy", "sell",
];

fn source_priority(source: &str) -> u8 {
    match source.to_ascii_uppercase().as_str() {
        "NSE" => 100,
        "ECONOMIC TIMES" => 80,
        "BUSINESS STANDARD" => 75,
        "MONEYCONTROL" => 70,
        "LIVEMINT" => 65,
        "NDTV PROFIT" => 60,
        "REUTERS" => 55,
        "GOOGLE NEWS" => 50,
        _ => 50,
    }
}

fn boilerplate_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\s*[-|:]\s*(Economic Times|Moneycontrol|Livemint|NDTV Profit|Business Standard|Reuters|Bloomberg|Times of India|Mint|Zee Business|Financial Express).*$",
        )
        .expect("valid boilerplate regex")
    })
}

fn liveblog_prefix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)^(live updates|stock price live|market highlights|share price today)\s*[:|-]\s*")
            .expect("valid liveblog prefix regex")
    })
}

fn token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[a-z0-9]{2,}").expect("valid token regex"))
}

fn normalize_title_tokens(title: &str) -> HashSet<String> {
    let no_pub = boilerplate_re().replace(title, "");
    let clean = liveblog_prefix_re().replace(&no_pub, "");
    let lower = clean.to_lowercase();

    token_re()
        .find_iter(&lower)
        .map(|m| m.as_str())
        .filter(|tok| !STOP_WORDS.contains(tok))
        .map(str::to_string)
        .collect()
}

fn is_liveblog(title: &str) -> bool {
    let lower = title.to_lowercase();
    lower.contains("live update")
        || lower.contains("share price today live")
        || lower.contains("stock price live")
}

fn is_jaccard_duplicate(a: &HashSet<String>, b: &HashSet<String>, threshold: f64) -> bool {
    if a.is_empty() || b.is_empty() {
        return false;
    }
    let intersection = a.intersection(b).count();
    let union = a.union(b).count();
    if union == 0 {
        return false;
    }
    (intersection as f64 / union as f64) >= threshold
}

struct SeenEntry {
    tokens: HashSet<String>,
    date_key: String,
    is_liveblog: bool,
}

/// Cross-feed semantic deduplication ported from `deduplicator.py`.
/// Keeps the highest-priority source (NSE > ET > BS > Moneycontrol > Livemint > Google News)
/// and throttles intraday liveblogs to at most 1 per symbol per day.
pub fn deduplicate_batch(
    mut candidates: Vec<NewArticle>,
    existing: &[ExistingArticleRef],
) -> Vec<NewArticle> {
    let mut seen_by_key: HashMap<String, Vec<SeenEntry>> = HashMap::new();

    for art in existing {
        let key = art.symbol.as_deref().unwrap_or("MARKET").to_string();
        let date_key = art.published_at.chars().take(10).collect();
        seen_by_key.entry(key).or_default().push(SeenEntry {
            tokens: normalize_title_tokens(&art.title),
            date_key,
            is_liveblog: is_liveblog(&art.title),
        });
    }

    candidates.sort_by_key(|a| std::cmp::Reverse(source_priority(&a.source)));

    let mut unique = Vec::with_capacity(candidates.len());
    for cand in candidates {
        let key = cand.symbol.as_deref().unwrap_or("MARKET").to_string();
        let tokens = normalize_title_tokens(&cand.title);
        let cand_liveblog = is_liveblog(&cand.title);
        let date_key: String = cand.published_at.chars().take(10).collect();

        let entries = seen_by_key.entry(key).or_default();
        let dup = entries.iter().any(|seen| {
            (cand_liveblog && seen.is_liveblog && seen.date_key == date_key)
                || is_jaccard_duplicate(&seen.tokens, &tokens, 0.50)
        });

        if !dup {
            entries.push(SeenEntry {
                tokens,
                date_key,
                is_liveblog: cand_liveblog,
            });
            unique.push(cand);
        }
    }

    unique
}

pub async fn run_scraper_loop(
    cfg: Config,
    db: Database,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut nse = match NseScraper::new(&cfg) {
        Ok(s) => s,
        Err(err) => {
            error!(error = %err, "failed to initialize NSE scraper");
            return;
        }
    };
    let rss = match RssScraper::new(&cfg) {
        Ok(s) => s,
        Err(err) => {
            error!(error = %err, "failed to initialize RSS scraper");
            return;
        }
    };

    let mut ticker = interval(Duration::from_secs(cfg.scrape_interval_secs));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    info!(
        interval_secs = cfg.scrape_interval_secs,
        "scraper loop started"
    );

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                run_single_cycle(&mut nse, &rss, &db).await;
            }
            _ = shutdown.changed() => {
                info!("scraper loop shutting down gracefully");
                break;
            }
        }
    }
}

async fn run_single_cycle(nse: &mut NseScraper, rss: &RssScraper, db: &Database) {
    let mut candidates = nse.fetch_recent().await;
    let rss_items = rss.fetch_all().await;
    candidates.extend(rss_items);

    let total_candidates = candidates.len();
    if total_candidates == 0 {
        info!("scrape cycle complete: 0 candidates fetched");
        return;
    }

    let db_for_dedup = db.clone();
    let existing = match tokio::task::spawn_blocking(move || db_for_dedup.recent_for_dedup(3)).await {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => {
            error!(error = %err, "failed to load recent rows for deduplication");
            Vec::new()
        }
        Err(err) => {
            error!(error = %err, "blocking task panic loading recent rows");
            Vec::new()
        }
    };

    let unique = deduplicate_batch(candidates, &existing);
    let unique_count = unique.len();

    let db_for_insert = db.clone();
    match tokio::task::spawn_blocking(move || db_for_insert.insert_batch(&unique)).await {
        Ok(Ok(inserted)) => {
            info!(
                candidates = total_candidates,
                after_dedup = unique_count,
                inserted = inserted,
                "scrape cycle complete"
            );
        }
        Ok(Err(err)) => error!(error = %err, "failed to insert scraped articles"),
        Err(err) => error!(error = %err, "blocking task panic inserting articles"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(url: &str, sym: Option<&str>, source: &str, title: &str, pub_at: &str) -> NewArticle {
        NewArticle {
            url: url.to_string(),
            symbol: sym.map(str::to_string),
            source: source.to_string(),
            title: title.to_string(),
            summary: None,
            published_at: pub_at.to_string(),
            fetched_at: pub_at.to_string(),
        }
    }

    #[test]
    fn test_deduplicate_prefers_nse_over_rss() {
        let batch = vec![
            cand(
                "https://rss.example/1",
                Some("TCS"),
                "Google News",
                "TCS reports Q3 net profit growth of 12 percent - Moneycontrol",
                "2026-12-23T10:00:00Z",
            ),
            cand(
                "https://nse.example/1",
                Some("TCS"),
                "NSE",
                "TCS reports Q3 net profit growth of 12 percent",
                "2026-12-23T09:59:00Z",
            ),
            cand(
                "https://rss.example/2",
                Some("INFY"),
                "Livemint",
                "Infosys announces major cloud partnership in Europe",
                "2026-12-23T10:05:00Z",
            ),
        ];

        let out = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 2);
        assert!(out.iter().any(|a| a.source == "NSE" && a.symbol.as_deref() == Some("TCS")));
        assert!(out.iter().any(|a| a.source == "Livemint" && a.symbol.as_deref() == Some("INFY")));
    }

    #[test]
    fn test_liveblog_throttled_per_symbol_per_day() {
        let batch = vec![
            cand(
                "https://a/1",
                Some("RELIANCE"),
                "Economic Times",
                "Live Updates: Reliance Q3 numbers awaited",
                "2026-12-23T09:00:00Z",
            ),
            cand(
                "https://b/2",
                Some("RELIANCE"),
                "Moneycontrol",
                "Reliance share price today live updates on expansion",
                "2026-12-23T11:00:00Z",
            ),
        ];

        let out = deduplicate_batch(batch, &[]);
        assert_eq!(out.len(), 1);
    }
}
