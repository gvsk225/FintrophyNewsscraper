pub mod classify;
pub mod dedup;
pub mod nse;
pub mod quality;
pub mod rss;
pub mod symbols;

use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::time::interval;
use tracing::{error, info};

use crate::config::Config;
use crate::db::Database;
use crate::models::NewArticle;
use crate::notify::{format_hourly_status, TelegramNotifier};
use crate::scraper::dedup::deduplicate_batch;
use crate::scraper::nse::NseScraper;
use crate::scraper::rss::RssScraper;
use crate::scraper::symbols::{try_refresh_symbols, SymbolIndex};

const SYMBOL_REFRESH_INTERVAL: Duration = Duration::from_secs(24 * 3600);
const DEDUP_LOOKBACK_DAYS: i64 = 4;

async fn load_or_refresh_symbols(
    cfg: &Config,
    db: &Database,
    last_refresh: &mut Option<Instant>,
) -> SymbolIndex {
    let needs_refresh = match last_refresh {
        None => true,
        Some(ts) => ts.elapsed() >= SYMBOL_REFRESH_INTERVAL,
    };

    if needs_refresh {
        if let Some(records) = try_refresh_symbols(cfg.http_timeout_secs).await {
            let db_clone = db.clone();
            let for_db = records.clone();
            if let Ok(Ok(n)) = tokio::task::spawn_blocking(move || db_clone.upsert_symbols(&for_db)).await {
                info!(upserted = n, "saved collated FYERS symbols to SQLite");
            }
            *last_refresh = Some(Instant::now());
            return SymbolIndex::from_records(&records);
        }
        *last_refresh = Some(Instant::now());
    }

    let db_clone = db.clone();
    match tokio::task::spawn_blocking(move || db_clone.load_all_symbols()).await {
        Ok(Ok(rows)) => SymbolIndex::from_records(&rows),
        _ => SymbolIndex::default(),
    }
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

    let mut symbol_index = SymbolIndex::default();
    let mut last_symbol_refresh: Option<Instant> = None;
    let mut did_backfill = false;

    let notifier = TelegramNotifier::from_env_values(&cfg.telegram_bot_token, &cfg.telegram_chat_id);
    if notifier.is_some() {
        info!(interval_secs = cfg.notify_interval_secs, "telegram hourly status notifications enabled");
    }
    let notify_interval = Duration::from_secs(cfg.notify_interval_secs);
    let mut last_notify_at: Option<Instant> = None;
    let mut new_since_notify = 0usize;
    let mut important_since_notify = 0usize;

    let mut ticker = interval(Duration::from_secs(cfg.scrape_interval_secs));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    info!(interval_secs = cfg.scrape_interval_secs, "scraper loop started");

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                // Refresh FYERS NSE+BSE symbol master once every 24h (and on first boot)
                if symbol_index.is_empty() || last_symbol_refresh.map(|t| t.elapsed() >= SYMBOL_REFRESH_INTERVAL).unwrap_or(true) {
                    symbol_index = load_or_refresh_symbols(&cfg, &db, &mut last_symbol_refresh).await;
                    info!(symbols = symbol_index.len(), "active FYERS symbol index ready");
                }

                // One-time 6-month (180-day) backfill only on a fresh/small DB (< 1,000 rows)
                let lookback_override = if !did_backfill {
                    did_backfill = true;
                    let db_check = db.clone();
                    let row_count = tokio::task::spawn_blocking(move || db_check.count_rows())
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .unwrap_or(0);
                    if row_count < 1000 { Some(180) } else { None }
                } else {
                    None
                };

                let (inserted, important_count) = run_single_cycle(&mut nse, &rss, &db, &symbol_index, lookback_override).await;
                new_since_notify += inserted;
                important_since_notify += important_count;

                if let Some(ref tg) = notifier {
                    let should_send = last_notify_at
                        .map(|t| t.elapsed() >= notify_interval)
                        .unwrap_or(true);
                    if should_send {
                        let db_stats = db.clone();
                        if let Ok(Ok((rows, syms, bytes))) = tokio::task::spawn_blocking(move || {
                            Ok::<_, anyhow::Error>((
                                db_stats.count_rows()?,
                                db_stats.count_symbols()?,
                                db_stats.size_bytes(),
                            ))
                        })
                        .await
                        {
                            let msg = format_hourly_status(
                                rows,
                                new_since_notify,
                                important_since_notify,
                                syms,
                                bytes,
                                &cfg.public_health_url,
                            );
                            tg.send_html(&msg).await;
                            new_since_notify = 0;
                            important_since_notify = 0;
                            last_notify_at = Some(Instant::now());
                        }
                    }
                }
            }
            _ = shutdown.changed() => {
                info!("scraper loop shutting down gracefully");
                break;
            }
        }
    }
}

async fn run_single_cycle(
    nse: &mut NseScraper,
    rss: &RssScraper,
    db: &Database,
    symbol_index: &SymbolIndex,
    lookback_override: Option<i64>,
) -> (usize, usize) {
    let mut nse_articles = match lookback_override {
        Some(days) => {
            info!(days = days, "running initial NSE 6-month backfill");
            nse.fetch_with_lookback(days).await
        }
        None => nse.fetch_recent().await,
    };

    // Enrich NSE articles with unified ISIN + BSE Security Code
    for art in &mut nse_articles {
        if art.isin.is_none() {
            if let Some(ref sym) = art.symbol {
                let (isin, bse_code) = symbol_index.lookup_ids(sym);
                art.isin = isin;
                art.bse_code = bse_code;
            }
        }
    }

    let mut candidates: Vec<(NewArticle, i32)> = nse_articles
        .into_iter()
        .map(|art| {
            let score = if art.importance == "important" { 100 } else { 40 };
            (art, score)
        })
        .collect();

    let (rss_items, rss_stats) = rss.fetch_all(symbol_index).await;
    candidates.extend(rss_items);

    let total_candidates = candidates.len();
    if total_candidates == 0 {
        info!(
            rss_spam = rss_stats.rejected_spam,
            rss_low_signal = rss_stats.rejected_low_signal,
            "scrape cycle complete: 0 candidates accepted"
        );
        return (0, 0);
    }

    let db_for_dedup = db.clone();
    let existing = match tokio::task::spawn_blocking(move || db_for_dedup.recent_for_dedup(DEDUP_LOOKBACK_DAYS)).await {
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

    let (unique, dedup_stats) = deduplicate_batch(candidates, &existing);
    let unique_count = unique.len();
    let important_count = unique.iter().filter(|a| a.importance == "important").count();

    let db_for_insert = db.clone();
    match tokio::task::spawn_blocking(move || db_for_insert.insert_batch(&unique)).await {
        Ok(Ok(inserted)) => {
            info!(
                candidates = total_candidates,
                rss_spam = rss_stats.rejected_spam,
                rss_low_signal = rss_stats.rejected_low_signal,
                dedup_total = dedup_stats.total_dropped(),
                dedup_url = dedup_stats.url_dups,
                dedup_exact = dedup_stats.exact_fp_dups,
                dedup_simhash = dedup_stats.simhash_dups,
                dedup_similarity = dedup_stats.similarity_dups,
                dedup_numeric = dedup_stats.numeric_event_dups,
                dedup_liveblog = dedup_stats.liveblog_dups,
                dedup_market_wrap = dedup_stats.market_wrap_dups,
                dedup_cross_bucket = dedup_stats.cross_bucket_dups,
                after_dedup = unique_count,
                inserted = inserted,
                "scrape cycle complete"
            );
            (inserted, if inserted > 0 { important_count.min(inserted) } else { 0 })
        }
        Ok(Err(err)) => {
            error!(error = %err, "failed to insert scraped articles");
            (0, 0)
        }
        Err(err) => {
            error!(error = %err, "blocking task panic inserting articles");
            (0, 0)
        }
    }
}
