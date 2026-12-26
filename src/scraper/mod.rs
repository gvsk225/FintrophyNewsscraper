mod bse;
pub mod classify;
pub mod dedup;
pub mod ipo;
pub mod nse;
pub mod quality;
pub mod rss;
pub mod symbols;

use std::time::{Duration, Instant};

use self::bse::BseScraper;
use chrono::{Days, FixedOffset, NaiveDate, Utc};
use tokio::sync::watch;
use tokio::time::interval;
use tracing::{error, info, warn};

use crate::config::Config;
use crate::db::{Database, SourceHealthUpdate};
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
            match tokio::task::spawn_blocking(move || db_clone.upsert_symbols(&for_db)).await {
                Ok(Ok(n)) => info!(upserted = n, "saved collated FYERS symbols to SQLite"),
                Ok(Err(err)) => error!(error = %err, "failed to save FYERS symbols"),
                Err(err) => error!(error = %err, "FYERS storage task failed"),
            }
            *last_refresh = Some(Instant::now());
            return SymbolIndex::from_records(&records);
        }
        *last_refresh = Some(Instant::now());
    }

    let db_clone = db.clone();
    match tokio::task::spawn_blocking(move || db_clone.load_all_symbols()).await {
        Ok(Ok(rows)) => {
            info!(cached = rows.len(), "loaded cached symbols");
            SymbolIndex::from_records(&rows)
        }
        _ => {
            error!("failed to load cached symbol master");
            SymbolIndex::default()
        }
    }
}

pub async fn run_scraper_loop(cfg: Config, db: Database, mut shutdown: watch::Receiver<bool>) {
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

    let mut bse = match BseScraper::new(&cfg) {
        Ok(s) => s,
        Err(err) => {
            error!(error = %err, "failed to initialize BSE scraper");
            return;
        }
    };
    let mut symbol_index = SymbolIndex::default();
    let mut last_symbol_refresh: Option<Instant> = None;
    let mut last_ipo_refresh: Option<Instant> = None;
    let ipo_scraper = ipo::IpoScraper::new(cfg.http_timeout_secs, &cfg.user_agent).ok();
    let ipo_interval = Duration::from_secs(6 * 3600);
    let mut cycle = 0u64;

    let notifier =
        TelegramNotifier::from_env_values(&cfg.telegram_bot_token, &cfg.telegram_chat_id);
    if notifier.is_some() {
        info!(
            interval_secs = cfg.notify_interval_secs,
            "telegram hourly status notifications enabled"
        );
    }
    let notify_interval = Duration::from_secs(cfg.notify_interval_secs);
    let mut last_notify_at: Option<Instant> = None;
    let mut new_since_notify = 0usize;
    let mut important_since_notify = 0usize;

    let mut ticker = interval(Duration::from_secs(cfg.scrape_interval_secs));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    info!(
        interval_secs = cfg.scrape_interval_secs,
        history_days = cfg.history_days,
        company_queries = cfg.company_queries,
        nse_lookback_days = cfg.nse_lookback_days,
        "scraper loop started"
    );

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                cycle += 1;
                let started = Instant::now();
                info!(cycle, "scrape cycle started");
                // Refresh FYERS NSE+BSE symbol master once every 24h (and on first boot)
                if symbol_index.is_empty() || last_symbol_refresh.map(|t| t.elapsed() >= SYMBOL_REFRESH_INTERVAL).unwrap_or(true) {
                    symbol_index = load_or_refresh_symbols(&cfg, &db, &mut last_symbol_refresh).await;
                    info!(symbols = symbol_index.len(), "active FYERS symbol index ready");
                }

                let (inserted, important_count) = run_single_cycle(&mut nse, &mut bse, &rss, &db, &symbol_index, &cfg).await;
                info!(cycle, inserted, important_count, elapsed_ms = started.elapsed().as_millis(), "scrape cycle finished");

                // Periodic SEBI DRHP/RHP filings & IPO digest sweep (every 6h)
                if let Some(ref ipo_s) = ipo_scraper {
                    let due = last_ipo_refresh.map(|t| t.elapsed() >= ipo_interval).unwrap_or(true);
                    if due {
                        let (filings, digests) = ipo_s.fetch_sebi_filings().await;
                        let db_ipo = db.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = db_ipo.upsert_ipo_filings(&filings);
                            let _ = db_ipo.upsert_ipo_digests(&digests);
                        })
                        .await;
                        last_ipo_refresh = Some(Instant::now());
                    }
                }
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
                            if tg.send_html(&msg).await {
                                new_since_notify = 0;
                                important_since_notify = 0;
                                last_notify_at = Some(Instant::now());
                            }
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

fn today_ist() -> NaiveDate {
    Utc::now()
        .with_timezone(&FixedOffset::east_opt(19800).unwrap())
        .date_naive()
}

fn history_window(
    db: &Database,
    feed: &str,
    days: i64,
    width: u64,
) -> Option<(NaiveDate, NaiveDate)> {
    let today = today_ist();
    let oldest = today - Days::new(days as u64);
    let end = match db.progress(feed) {
        Ok(Some(value)) => match value.parse::<NaiveDate>() {
            Ok(date) => date.pred_opt()?,
            Err(err) => {
                error!(feed, value, error = %err, "invalid history checkpoint");
                return None;
            }
        },
        Ok(None) => today - Days::new(2),
        Err(err) => {
            error!(feed, error = %err, "failed to read history progress");
            return None;
        }
    };
    if end < oldest {
        return None;
    }
    Some(((end - Days::new(width - 1)).max(oldest), end))
}

async fn persist_source_statuses(db: &Database, mut updates: Vec<SourceHealthUpdate>) {
    let db_status = db.clone();
    if let Err(err) = tokio::task::spawn_blocking(move || {
        let latest = db_status.latest_published_by_bucket().unwrap_or_default();
        for u in &mut updates {
            if let Some(ts) = latest.get(&u.source) {
                u.latest_published_at = Some(ts.clone());
            }
        }
        db_status.record_source_statuses(&updates)
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(|res| res)
    {
        error!(error = %err, "failed to persist per-source freshness status");
    }
}

async fn run_single_cycle(
    nse: &mut NseScraper,
    bse: &mut BseScraper,
    rss: &RssScraper,
    db: &Database,
    symbol_index: &SymbolIndex,
    cfg: &Config,
) -> (usize, usize) {
    let attempted_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let mut progress = Vec::new();
    let mut historical_ranges = Vec::new();
    let (nse_recent, mut nse_ok, mut nse_failed, mut nse_err) = nse.fetch_recent().await;
    let mut nse_rows = nse_recent.len();
    let mut filings = nse_recent;
    for (feed, index, actions) in [
        ("nse_equities", "equities", false),
        ("nse_sme", "sme", false),
        ("nse_actions", "equities", true),
        ("nse_sme_actions", "sme", true),
    ] {
        let width = if actions { 7 } else { 2 };
        if let Some((start, end)) = history_window(db, feed, cfg.history_days, width) {
            info!(feed, %start, %end, "NSE history window started");
            match nse.fetch_window(index, actions, start, end).await {
                Ok(items) => {
                    nse_ok += 1;
                    nse_rows += items.len();
                    filings.extend(items);
                    historical_ranges.push((start, end));
                    progress.push((feed, start.to_string()));
                }
                Err(err) => {
                    nse_failed += 1;
                    nse_err = Some(err.to_string());
                    warn!(feed, %start, %end, error = %err, "NSE history window failed");
                }
            }
        }
    }
    let nse_status = SourceHealthUpdate {
        source: "NSE".into(),
        attempted_at: attempted_at.clone(),
        succeeded: nse_ok > 0 && nse_failed == 0,
        error: if nse_failed > 0 {
            Some(format!(
                "{nse_failed}/{} NSE windows failed: {}",
                nse_ok + nse_failed,
                nse_err.unwrap_or_else(|| "unknown error".into())
            ))
        } else if nse_ok == 0 {
            Some("No NSE windows completed".into())
        } else {
            None
        },
        rows_last_cycle: nse_rows,
        latest_published_at: None,
    };

    let mut bse_complete_days = 0usize;
    let mut bse_partial_days = 0usize;
    let mut bse_failed_days = 0usize;
    let mut bse_blocked = false;
    let mut bse_err: Option<String> = None;
    let mut bse_rows = 0usize;

    if symbol_index.is_empty() {
        bse_err = Some("FYERS symbol master unavailable".into());
        warn!("BSE and company searches require the FYERS symbol master");
    } else {
        let today = today_ist();
        let mut dates = vec![today, today - Days::new(1)];
        if let Some((date, _)) = history_window(db, "bse", cfg.history_days, 1) {
            dates.push(date);
        }
        for date in dates {
            info!(%date, "BSE collection started");
            match bse.fetch_day(date, symbol_index).await {
                Ok(res) => {
                    let has_articles = !res.articles.is_empty();
                    bse_rows += res.articles.len();
                    filings.extend(res.articles);
                    if date < today - Days::new(1) {
                        if has_articles {
                            historical_ranges.push((date, date));
                        }
                        if res.complete {
                            progress.push(("bse", date.to_string()));
                        } else {
                            warn!(
                                %date,
                                distinct_ids = res.distinct_ids,
                                reported_total = ?res.reported_total,
                                "BSE historical day incomplete; retaining rows and retrying date next cycle"
                            );
                        }
                    }
                    if res.complete {
                        bse_complete_days += 1;
                    } else {
                        bse_partial_days += 1;
                        bse_err = res.error.or(bse_err);
                    }
                    if res.blocked {
                        bse_blocked = true;
                        break;
                    }
                }
                Err(err) => {
                    bse_failed_days += 1;
                    bse_err = Some(err.to_string());
                    warn!(%date, error = %err, "BSE collection failed");
                    if err.downcast_ref::<reqwest::Error>().is_some_and(|e| {
                        matches!(
                            e.status(),
                            Some(
                                reqwest::StatusCode::TOO_MANY_REQUESTS
                                    | reqwest::StatusCode::FORBIDDEN
                            )
                        )
                    }) {
                        bse_blocked = true;
                        break;
                    }
                }
            }
        }
    }
    let bse_status = SourceHealthUpdate {
        source: "BSE".into(),
        attempted_at: attempted_at.clone(),
        succeeded: !bse_blocked
            && bse_failed_days == 0
            && bse_partial_days == 0
            && bse_complete_days > 0,
        error: if bse_blocked || bse_failed_days > 0 || bse_partial_days > 0 {
            bse_err.or_else(|| Some("BSE collection incomplete".into()))
        } else if bse_complete_days == 0 {
            bse_err.or_else(|| Some("No BSE days completed".into()))
        } else {
            None
        },
        rows_last_cycle: bse_rows,
        latest_published_at: None,
    };
    let mut mapped = 0;
    for art in &mut filings {
        if let Some(sym) = &art.symbol {
            let (isin, code) = symbol_index.lookup_ids(sym);
            art.isin = isin.or(art.isin.take());
            art.bse_code = code.or(art.bse_code.take());
            mapped += usize::from(art.isin.is_some());
        }
    }
    info!(
        filings = filings.len(),
        mapped, "exchange collection complete"
    );
    let mut candidates: Vec<_> = filings
        .into_iter()
        .map(|art| {
            let score = if art.importance == "important" {
                100
            } else {
                40
            };
            (art, score)
        })
        .collect();
    let offset = db
        .progress("company_rss")
        .unwrap_or_else(|err| {
            error!(error = %err, "failed to load company search position");
            None
        })
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let (rss_items, rss_stats, next) = rss
        .fetch_all(symbol_index, offset, cfg.company_queries)
        .await;
    if next != offset {
        progress.push(("company_rss", next.to_string()));
    }
    let rss_rows = rss_items.len();
    let rss_status = SourceHealthUpdate {
        source: "RSS".into(),
        attempted_at,
        succeeded: rss_stats.feeds_total > 0 && rss_stats.failed * 2 < rss_stats.feeds_total,
        error: if rss_stats.failed > 0 {
            Some(format!(
                "{}/{} RSS feeds failed",
                rss_stats.failed, rss_stats.feeds_total
            ))
        } else if rss_stats.feeds_total == 0 {
            Some("No RSS feeds attempted".into())
        } else {
            None
        },
        rows_last_cycle: rss_rows,
        latest_published_at: None,
    };
    let source_updates = vec![nse_status, bse_status, rss_status];
    candidates.extend(rss_items);
    let total_candidates = candidates.len();
    info!(
        total_candidates,
        "loading recent articles for duplicate filtering"
    );
    let db_for_dedup = db.clone();
    let existing = match tokio::task::spawn_blocking(move || {
        db_for_dedup.recent_for_dedup(DEDUP_LOOKBACK_DAYS, &historical_ranges)
    })
    .await
    {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => {
            error!(error = %err, "failed to load recent rows for deduplication");
            persist_source_statuses(db, source_updates).await;
            return (0, 0);
        }
        Err(err) => {
            error!(error = %err, "blocking task panic loading recent rows");
            persist_source_statuses(db, source_updates).await;
            return (0, 0);
        }
    };

    info!(
        existing = existing.len(),
        total_candidates, "duplicate filtering started"
    );
    let (unique, dedup_stats) = deduplicate_batch(candidates, &existing);
    let ipo_news_digests = ipo::extract_ipo_digests_from_articles(&unique);
    let unique_count = unique.len();
    info!(
        unique_count,
        dropped = dedup_stats.total_dropped(),
        "writing SQLite batch"
    );

    let mut sources = std::collections::BTreeMap::new();
    for item in &unique {
        *sources.entry(item.source.clone()).or_insert(0usize) += 1;
    }
    info!(
        ?sources,
        ?progress,
        "batch by source and pending checkpoints"
    );
    let db_for_insert = db.clone();
    let result = match tokio::task::spawn_blocking(move || {
        let res = db_for_insert.insert_with_progress(&unique, &progress)?;
        if !ipo_news_digests.is_empty() {
            let _ = db_for_insert.upsert_ipo_digests(&ipo_news_digests);
        }
        Ok::<_, anyhow::Error>(res)
    })
    .await
    {
        Ok(Ok((inserted, important_count))) => {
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
                inserted,
                important_count,
                existing_urls = unique_count - inserted,
                rss_failed = rss_stats.failed,
                "scrape cycle complete"
            );
            (inserted, important_count)
        }
        Ok(Err(err)) => {
            error!(error = %err, "failed to insert scraped articles");
            (0, 0)
        }
        Err(err) => {
            error!(error = %err, "blocking task panic inserting articles");
            (0, 0)
        }
    };
    persist_source_statuses(db, source_updates).await;
    result
}
