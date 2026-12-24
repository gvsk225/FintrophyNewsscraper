use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::{FixedOffset, NaiveDateTime, TimeZone, Utc};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, ACCEPT_LANGUAGE, REFERER};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::models::{truncate_chars, NewArticle};

const WARMUP_PATHS: &[&str] = &[
    "/reports-indices-fii-dii-trading-activity",
    "/market-data/live-equity-market",
    "/",
];

const ANNOUNCEMENTS_FALLBACK_URL: &str =
    "https://www.nseindia.com/companies-listing/corporate-filings/announcements";
const ANNOUNCEMENTS_REFERER_PATH: &str =
    "/companies-listing/corporate-filings/announcements";

#[derive(Debug, Deserialize)]
struct RawAnnouncement {
    symbol: Option<String>,
    desc: Option<String>,
    #[serde(rename = "attchmntText")]
    attchmnt_text: Option<String>,
    sm_name: Option<String>,
    #[serde(rename = "attchmntFile")]
    attchmnt_file: Option<String>,
    sort_date: Option<String>,
}

pub struct NseScraper {
    client: Client,
    base_url: String,
    lookback_days: i64,
    cookie_ttl: Duration,
    rate_limit: Duration,
    bootstrapped_at: Option<Instant>,
    last_request_at: Option<Instant>,
}

impl NseScraper {
    pub fn new(cfg: &Config) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json,text/html;q=0.9,*/*;q=0.8"),
        );
        headers.insert(
            ACCEPT_LANGUAGE,
            HeaderValue::from_static("en-US,en;q=0.9"),
        );

        let client = Client::builder()
            .user_agent(&cfg.user_agent)
            .default_headers(headers)
            .cookie_store(true)
            .timeout(Duration::from_secs(cfg.http_timeout_secs))
            .build()
            .context("failed to build NSE reqwest client")?;

        Ok(Self {
            client,
            base_url: cfg.nse_base_url.clone(),
            lookback_days: cfg.nse_lookback_days,
            cookie_ttl: Duration::from_secs(cfg.nse_cookie_ttl_secs),
            rate_limit: Duration::from_millis(cfg.nse_rate_limit_ms),
            bootstrapped_at: None,
            last_request_at: None,
        })
    }

    async fn pace(&mut self) {
        if let Some(last) = self.last_request_at {
            let elapsed = last.elapsed();
            if elapsed < self.rate_limit {
                sleep(self.rate_limit - elapsed).await;
            }
        }
        self.last_request_at = Some(Instant::now());
    }

    /// Warms up the session by hitting NSE landing pages to acquire valid Akamai cookies (`nsit`/`ak_bmsc`).
    async fn bootstrap(&mut self) {
        let mut ok = false;
        for path in WARMUP_PATHS {
            let url = format!("{}{}", self.base_url, path);
            match self
                .client
                .get(&url)
                .header(REFERER, &self.base_url)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() || resp.cookies().next().is_some() => {
                    ok = true;
                    break;
                }
                Ok(resp) => {
                    debug!(url = %url, status = %resp.status(), "nse warmup non-200");
                }
                Err(err) => {
                    warn!(url = %url, error = %err, "nse warmup failed");
                }
            }
        }
        self.bootstrapped_at = Some(Instant::now());
        info!(success = ok, "nse session bootstrapped");
    }

    async fn ensure_session(&mut self) {
        let needs_bootstrap = match self.bootstrapped_at {
            None => true,
            Some(ts) => ts.elapsed() > self.cookie_ttl,
        };
        if needs_bootstrap {
            self.bootstrap().await;
        }
    }

    async fn fetch_index(
        &mut self,
        index: &str,
        from_date: &str,
        to_date: &str,
    ) -> Result<Vec<RawAnnouncement>> {
        let referer = format!("{}{}", self.base_url, ANNOUNCEMENTS_REFERER_PATH);
        let url = format!("{}/api/corporate-announcements", self.base_url);

        for refreshed in [false, true] {
            self.ensure_session().await;
            self.pace().await;

            let resp = self
                .client
                .get(&url)
                .query(&[
                    ("index", index),
                    ("from_date", from_date),
                    ("to_date", to_date),
                ])
                .header(REFERER, &referer)
                .send()
                .await
                .with_context(|| format!("NSE request failed for index={index}"))?;

            let status = resp.status();
            let is_json = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|ct| ct.to_ascii_lowercase().starts_with("application/json"))
                .unwrap_or(false);

            if status == StatusCode::OK && is_json {
                let items: Vec<RawAnnouncement> = resp
                    .json()
                    .await
                    .with_context(|| format!("failed to parse NSE JSON for index={index}"))?;
                return Ok(items);
            }

            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) || !is_json {
                if !refreshed {
                    warn!(
                        status = %status,
                        index = index,
                        is_json = is_json,
                        "nse blocked or non-JSON; re-bootstrapping session"
                    );
                    self.bootstrapped_at = None;
                    continue;
                }
                bail!("NSE hard-blocked after session refresh (index={index}, status={status})");
            }

            bail!("NSE unexpected response (index={index}, status={status})");
        }

        bail!("NSE fetch exhausted retries for index={index}")
    }

    /// Fetches official corporate announcements for both mainboard equities and NSE Emerge SMEs.
    pub async fn fetch_recent(&mut self) -> Vec<NewArticle> {
        let ist = FixedOffset::east_opt(5 * 3600 + 30 * 60).expect("valid IST offset");
        let now_ist = Utc::now().with_timezone(&ist);
        let start_ist = now_ist - chrono::Duration::days(self.lookback_days);
        let from_str = start_ist.format("%d-%m-%Y").to_string();
        let to_str = now_ist.format("%d-%m-%Y").to_string();
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

        let mut articles = Vec::new();

        for index in ["equities", "sme"] {
            match self.fetch_index(index, &from_str, &to_str).await {
                Ok(items) => {
                    let parsed = parse_items(items, &fetched_at);
                    info!(index = index, count = parsed.len(), "nse announcements fetched");
                    articles.extend(parsed);
                }
                Err(err) => {
                    if index == "equities" {
                        warn!(error = %err, "nse equities fetch failed");
                    } else {
                        debug!(error = %err, "nse sme fetch failed");
                    }
                }
            }
        }

        articles
    }
}

fn parse_nse_timestamp_utc(raw: Option<&str>) -> String {
    let ist = FixedOffset::east_opt(5 * 3600 + 30 * 60).expect("valid IST offset");
    if let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) {
        for fmt in ["%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S"] {
            if let Ok(naive) = NaiveDateTime::parse_from_str(s, fmt) {
                if let Some(dt_ist) = ist.from_local_datetime(&naive).single() {
                    return dt_ist.with_timezone(&Utc).format("%Y-%m-%dT%H:%M:%SZ").to_string();
                }
            }
        }
    }
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn parse_items(raw_data: Vec<RawAnnouncement>, fetched_at: &str) -> Vec<NewArticle> {
    let mut out = Vec::with_capacity(raw_data.len());

    for item in raw_data {
        let Some(raw_sym) = item.symbol else {
            continue;
        };
        let symbol = raw_sym.trim().to_uppercase();
        if symbol.is_empty() {
            continue;
        }

        let desc = html_escape::decode_html_entities(
            item.desc.as_deref().unwrap_or("Corporate Announcement"),
        )
        .trim()
        .to_string();

        let att_text = html_escape::decode_html_entities(
            item.attchmnt_text.as_deref().unwrap_or(&desc),
        )
        .trim()
        .to_string();

        let company_name = html_escape::decode_html_entities(
            item.sm_name.as_deref().unwrap_or(&symbol),
        )
        .trim()
        .to_string();

        let title = format!("{company_name}: {desc}");
        let summary_src = if att_text.is_empty() { &title } else { &att_text };
        let summary = Some(truncate_chars(summary_src, 500));

        let url = match item.attchmnt_file.as_deref().map(str::trim) {
            Some(u) if u.starts_with("http") => u.to_string(),
            _ => ANNOUNCEMENTS_FALLBACK_URL.to_string(),
        };

        let published_at = parse_nse_timestamp_utc(item.sort_date.as_deref());

        out.push(NewArticle {
            url,
            symbol: Some(symbol),
            source: "NSE".to_string(),
            title,
            summary,
            published_at,
            fetched_at: fetched_at.to_string(),
        });
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_nse_timestamp_ist_to_utc() {
        assert_eq!(
            parse_nse_timestamp_utc(Some("2026-12-23 15:30:00")),
            "2026-12-23T10:00:00Z"
        );
        assert_eq!(
            parse_nse_timestamp_utc(Some("23-Dec-2026 09:15:00")),
            "2026-12-23T03:45:00Z"
        );
    }

    #[test]
    fn test_parse_items_unescapes_html_and_builds_article() {
        let raw = vec![RawAnnouncement {
            symbol: Some(" tcs ".to_string()),
            desc: Some("Board Meeting &amp; Dividend".to_string()),
            attchmnt_text: Some("Outcome of board meeting &amp; interim dividend".to_string()),
            sm_name: Some("Tata Consultancy Services".to_string()),
            attchmnt_file: Some("https://nsearchives.nseindia.com/corporate/TCS.pdf".to_string()),
            sort_date: Some("2026-12-23 15:30:00".to_string()),
        }];

        let items = parse_items(raw, "2026-12-23T10:05:00Z");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].symbol.as_deref(), Some("TCS"));
        assert_eq!(items[0].title, "Tata Consultancy Services: Board Meeting & Dividend");
        assert_eq!(items[0].source, "NSE");
        assert_eq!(items[0].published_at, "2026-12-23T10:00:00Z");
    }
}
