use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::{FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, ACCEPT_LANGUAGE, REFERER};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::models::{truncate_chars, NewArticle};
use crate::scraper::classify::classify;

const WARMUP_PATHS: &[&str] = &[
    "/reports-indices-fii-dii-trading-activity",
    "/market-data/live-equity-market",
    "/",
];

const ANNOUNCEMENTS_FALLBACK_URL: &str =
    "https://www.nseindia.com/companies-listing/corporate-filings/announcements";
const ANNOUNCEMENTS_REFERER_PATH: &str = "/companies-listing/corporate-filings/announcements";
const ACTIONS_FALLBACK_URL: &str =
    "https://www.nseindia.com/companies-listing/corporate-filings-actions";
const ACTIONS_REFERER_PATH: &str = "/companies-listing/corporate-filings-actions";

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
    an_dt: Option<String>,
    sm_isin: Option<String>,
    seq_id: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct RawCorporateAction {
    symbol: Option<String>,
    comp: Option<String>,
    subject: Option<String>,
    #[serde(rename = "exDate")]
    ex_date: Option<String>,
    #[serde(rename = "recDate")]
    rec_date: Option<String>,
    series: Option<String>,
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
        headers.insert(ACCEPT_LANGUAGE, HeaderValue::from_static("en-US,en;q=0.9"));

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

    async fn get_json<T: serde::de::DeserializeOwned>(
        &mut self,
        path: &str,
        referer_path: &str,
        query: &[(&str, &str)],
    ) -> Result<T> {
        let referer = format!("{}{}", self.base_url, referer_path);
        let url = format!("{}{}", self.base_url, path);

        for refreshed in [false, true] {
            self.ensure_session().await;
            self.pace().await;

            let started = Instant::now();
            let resp = self
                .client
                .get(&url)
                .query(query)
                .header(REFERER, &referer)
                .send()
                .await
                .with_context(|| format!("NSE request failed for {path}"))?;

            let status = resp.status();
            let is_json = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|ct| ct.to_ascii_lowercase().starts_with("application/json"))
                .unwrap_or(false);

            info!(path, ?query, %status, is_json, elapsed_ms = started.elapsed().as_millis(), "NSE response");
            if status == StatusCode::OK && is_json {
                let parsed: T = resp
                    .json()
                    .await
                    .with_context(|| format!("failed to parse NSE JSON for {path}"))?;
                return Ok(parsed);
            }

            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) || !is_json {
                if !refreshed {
                    warn!(status = %status, path = path, is_json = is_json, "nse blocked or non-JSON; re-bootstrapping");
                    self.bootstrapped_at = None;
                    continue;
                }
                bail!("NSE hard-blocked after session refresh ({path}, status={status})");
            }

            bail!("NSE unexpected response ({path}, status={status})");
        }

        bail!("NSE fetch exhausted retries for {path}")
    }

    pub async fn fetch_recent(&mut self) -> (Vec<NewArticle>, usize, usize, Option<String>) {
        let today = super::today_ist();
        let start = today - chrono::Duration::days(self.lookback_days.min(7));
        let mut articles = Vec::new();
        let mut ok_windows = 0usize;
        let mut failed_windows = 0usize;
        let mut last_error: Option<String> = None;
        for index in ["equities", "sme"] {
            for actions in [false, true] {
                match self.fetch_window(index, actions, start, today).await {
                    Ok(items) => {
                        ok_windows += 1;
                        articles.extend(items);
                    }
                    Err(err) => {
                        failed_windows += 1;
                        last_error = Some(err.to_string());
                        warn!(index, actions, error = %err, "NSE recent fetch failed");
                    }
                }
            }
        }
        (articles, ok_windows, failed_windows, last_error)
    }

    pub async fn fetch_window(
        &mut self,
        index: &str,
        actions: bool,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<Vec<NewArticle>> {
        let from = start.format("%d-%m-%Y").to_string();
        let to = end.format("%d-%m-%Y").to_string();
        let query = [("index", index), ("from_date", &from), ("to_date", &to)];
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let (raw, articles) = if actions {
            let rows: Vec<RawCorporateAction> = self
                .get_json(
                    "/api/corporates-corporateActions",
                    ACTIONS_REFERER_PATH,
                    &query,
                )
                .await?;
            (rows.len(), parse_corporate_actions(rows, &fetched_at))
        } else {
            let rows: Vec<RawAnnouncement> = self
                .get_json(
                    "/api/corporate-announcements",
                    ANNOUNCEMENTS_REFERER_PATH,
                    &query,
                )
                .await?;
            (rows.len(), parse_announcements(rows, &fetched_at))
        };
        info!(index, actions, %start, %end, raw, accepted = articles.len(),
            skipped = raw - articles.len(), "NSE filings parsed");
        Ok(articles)
    }
}

pub(super) fn parse_nse_timestamp_utc(raw: Option<&str>) -> String {
    let ist = FixedOffset::east_opt(5 * 3600 + 30 * 60).expect("valid IST offset");
    if let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) {
        for fmt in [
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S",
            "%d-%b-%Y %H:%M:%S",
        ] {
            if let Ok(naive) = NaiveDateTime::parse_from_str(s, fmt) {
                if let Some(dt_ist) = ist.from_local_datetime(&naive).single() {
                    return dt_ist
                        .with_timezone(&Utc)
                        .format("%Y-%m-%dT%H:%M:%SZ")
                        .to_string();
                }
            }
        }
        if let Ok(d) = NaiveDate::parse_from_str(s, "%d-%b-%Y") {
            if let Some(naive) = d.and_hms_opt(9, 0, 0) {
                if let Some(dt_ist) = ist.from_local_datetime(&naive).single() {
                    return dt_ist
                        .with_timezone(&Utc)
                        .format("%Y-%m-%dT%H:%M:%SZ")
                        .to_string();
                }
            }
        }
    }
    warn!(
        ?raw,
        "missing or invalid exchange timestamp, using fetch time"
    );
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn parse_announcements(raw_data: Vec<RawAnnouncement>, fetched_at: &str) -> Vec<NewArticle> {
    let mut out = Vec::with_capacity(raw_data.len());

    for item in raw_data {
        let Some(raw_sym) = item.symbol else { continue };
        let symbol = raw_sym.trim().to_uppercase();
        if symbol.is_empty() {
            continue;
        }

        let desc = html_escape::decode_html_entities(
            item.desc.as_deref().unwrap_or("Corporate Announcement"),
        )
        .trim()
        .to_string();

        let att_text =
            html_escape::decode_html_entities(item.attchmnt_text.as_deref().unwrap_or(&desc))
                .trim()
                .to_string();

        let company_name =
            html_escape::decode_html_entities(item.sm_name.as_deref().unwrap_or(&symbol))
                .trim()
                .to_string();

        let generic = matches!(
            desc.to_ascii_lowercase().as_str(),
            "general updates" | "updates"
        );
        let title = if generic && !att_text.is_empty() {
            format!("{company_name}: {}", truncate_chars(&att_text, 180))
        } else {
            format!("{company_name}: {desc}")
        };
        let summary_src = if att_text.is_empty() {
            &title
        } else {
            &att_text
        };
        let summary = Some(truncate_chars(summary_src, 500));

        let url = match item.attchmnt_file.as_deref().map(str::trim) {
            Some(u) if u.starts_with("http") => u.to_string(),
            _ => {
                let id = item
                    .seq_id
                    .as_ref()
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| {
                        format!("{}-{}", item.sort_date.as_deref().unwrap_or_default(), desc)
                    });
                let mut link = reqwest::Url::parse(ANNOUNCEMENTS_FALLBACK_URL).unwrap();
                link.query_pairs_mut()
                    .append_pair("symbol", &symbol)
                    .append_pair("filing", &id);
                link.to_string()
            }
        };

        let published_at =
            parse_nse_timestamp_utc(item.sort_date.as_deref().or(item.an_dt.as_deref()));
        let (category, importance) = classify(&format!("{desc} {att_text}"), "NSE", "announcement");

        out.push(NewArticle {
            url,
            symbol: Some(symbol),
            isin: item.sm_isin.filter(|s| !s.is_empty()),
            bse_code: None,
            source: "NSE".to_string(),
            category: category.to_string(),
            importance: importance.to_string(),
            title,
            summary,
            published_at,
            fetched_at: fetched_at.to_string(),
        });
    }

    out
}

fn parse_corporate_actions(raw_data: Vec<RawCorporateAction>, fetched_at: &str) -> Vec<NewArticle> {
    let mut out = Vec::with_capacity(raw_data.len());

    for item in raw_data {
        let Some(raw_sym) = item.symbol else { continue };
        let symbol = raw_sym.trim().to_uppercase();
        if symbol.is_empty() {
            continue;
        }

        let company = html_escape::decode_html_entities(item.comp.as_deref().unwrap_or(&symbol))
            .trim()
            .to_string();
        let subject = html_escape::decode_html_entities(
            item.subject.as_deref().unwrap_or("Corporate Action"),
        )
        .trim()
        .to_string();
        let ex_date = item.ex_date.as_deref().unwrap_or("").trim();
        let rec_date = item.rec_date.as_deref().unwrap_or("").trim();
        let series = item.series.as_deref().unwrap_or("EQ").trim();

        let title = format!("{company}: {subject}");
        let summary_text = format!(
            "{} | Ex-Date: {} | Record Date: {} | Series: {}",
            subject,
            if ex_date.is_empty() { "-" } else { ex_date },
            if rec_date.is_empty() { "-" } else { rec_date },
            series
        );

        // Unique deterministic URL fragment so each corporate action row is deduplicated cleanly
        let slug_subject: String = subject
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .take(24)
            .collect();
        let url = format!("{ACTIONS_FALLBACK_URL}#{symbol}-{ex_date}-{slug_subject}");
        let published_at = parse_nse_timestamp_utc(if ex_date.is_empty() {
            None
        } else {
            Some(ex_date)
        });
        let (category, importance) = classify(&subject, "NSE Corporate Action", "corporate_action");

        out.push(NewArticle {
            url,
            symbol: Some(symbol),
            isin: None,
            bse_code: None,
            source: "NSE Corporate Action".to_string(),
            category: category.to_string(),
            importance: importance.to_string(),
            title,
            summary: Some(truncate_chars(&summary_text, 500)),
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
            parse_nse_timestamp_utc(Some("23-Dec-2026")),
            "2026-12-23T03:30:00Z"
        );
    }

    #[test]
    fn test_parse_corporate_actions_builds_article() {
        let raw = vec![RawCorporateAction {
            symbol: Some("TCS".to_string()),
            comp: Some("Tata Consultancy Services Limited".to_string()),
            subject: Some("Interim Dividend - Rs 10 Per Share".to_string()),
            ex_date: Some("23-Dec-2026".to_string()),
            rec_date: Some("23-Dec-2026".to_string()),
            series: Some("EQ".to_string()),
        }];

        let items = parse_corporate_actions(raw, "2026-12-23T10:05:00Z");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].source, "NSE Corporate Action");
        assert_eq!(items[0].category, "dividend");
        assert_eq!(items[0].importance, "important");
        assert!(items[0].url.contains("#TCS-23-Dec-2026-"));
    }
}
