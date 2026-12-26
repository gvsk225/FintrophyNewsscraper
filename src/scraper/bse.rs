use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{NaiveDate, Utc};
use reqwest::Client;
use serde::Deserialize;
use tracing::{info, warn};

use super::{classify::classify, nse::parse_nse_timestamp_utc, symbols::SymbolIndex};
use crate::{
    config::Config,
    models::{truncate_chars, NewArticle},
};

const ENDPOINT: &str = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w";
const SITE: &str = "https://www.bseindia.com/";
const ANN_PAGE: &str = "https://www.bseindia.com/corporates/ann.html";

#[derive(Deserialize)]
struct Page {
    #[serde(rename = "Table")]
    rows: Vec<Filing>,
    #[serde(rename = "Table1", default)]
    totals: Vec<Total>,
}

#[derive(Deserialize)]
struct Total {
    #[serde(rename = "ROWCNT")]
    count: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
struct Filing {
    scrip_cd: u64,
    newsid: String,
    news_dt: String,
    slongname: Option<String>,
    newssub: Option<String>,
    headline: Option<String>,
    attachmentname: Option<String>,
    categoryname: Option<String>,
}

#[derive(Debug, Default)]
pub struct BseDayResult {
    pub articles: Vec<NewArticle>,
    pub complete: bool,
    pub reported_total: Option<usize>,
    pub distinct_ids: usize,
    pub pages: usize,
    pub unmapped: usize,
    pub blocked: bool,
    pub error: Option<String>,
}

enum PageOutcome {
    Complete,
    Continue,
    Stalled(String),
}

struct DayCollector {
    articles: Vec<NewArticle>,
    seen_urls: HashSet<String>,
    seen_ids: HashSet<String>,
    reported_total: Option<usize>,
    pages: usize,
    unmapped: usize,
}

impl DayCollector {
    fn new() -> Self {
        Self {
            articles: Vec::new(),
            seen_urls: HashSet::new(),
            seen_ids: HashSet::new(),
            reported_total: None,
            pages: 0,
            unmapped: 0,
        }
    }

    fn ingest_page(
        &mut self,
        rows: Vec<Filing>,
        total: Option<usize>,
        index: &SymbolIndex,
        fetched_at: &str,
    ) -> PageOutcome {
        self.pages += 1;
        if let Some(n) = total {
            self.reported_total = Some(n);
        }
        let row_count = rows.len();
        let prev_distinct = self.seen_ids.len();

        for row in rows {
            let trimmed_id = row.newsid.trim();
            let id_key = if !trimmed_id.is_empty() {
                trimmed_id.to_string()
            } else {
                format!("{}:{}:{:?}", row.scrip_cd, row.news_dt, row.attachmentname)
            };
            self.seen_ids.insert(id_key);

            if let Some(article) = row.article(index, fetched_at) {
                if self.seen_urls.insert(article.url.clone()) {
                    self.articles.push(article);
                }
            } else {
                self.unmapped += 1;
            }
        }

        let distinct = self.seen_ids.len();
        if self.reported_total.is_some_and(|n| distinct >= n)
            || (self.reported_total.is_none() && row_count < 50)
        {
            PageOutcome::Complete
        } else if row_count == 0 {
            PageOutcome::Stalled(
                "BSE returned an empty page before reaching the reported total".into(),
            )
        } else if distinct == prev_distinct {
            PageOutcome::Stalled("BSE repeated a page without new distinct filing IDs".into())
        } else {
            PageOutcome::Continue
        }
    }

    fn finish(self, complete: bool, blocked: bool, error: Option<String>) -> BseDayResult {
        BseDayResult {
            articles: self.articles,
            complete,
            reported_total: self.reported_total,
            distinct_ids: self.seen_ids.len(),
            pages: self.pages,
            unmapped: self.unmapped,
            blocked,
            error,
        }
    }
}

fn build_client(user_agent: &str, timeout_secs: u64) -> Result<Client> {
    Ok(Client::builder()
        .user_agent(user_agent)
        .cookie_store(true)
        .timeout(Duration::from_secs(timeout_secs))
        .build()?)
}

pub struct BseScraper {
    client: Client,
    user_agent: String,
    timeout_secs: u64,
    pace: Duration,
    warmed: bool,
}

impl BseScraper {
    pub fn new(cfg: &Config) -> Result<Self> {
        Ok(Self {
            client: build_client(&cfg.user_agent, cfg.http_timeout_secs)?,
            user_agent: cfg.user_agent.clone(),
            timeout_secs: cfg.http_timeout_secs,
            pace: Duration::from_millis(cfg.nse_rate_limit_ms.max(600)),
            warmed: false,
        })
    }

    fn reset_client(&mut self) {
        self.warmed = false;
        match build_client(&self.user_agent, self.timeout_secs) {
            Ok(client) => self.client = client,
            Err(err) => warn!(error = %err, "failed to rebuild BSE HTTP client after block"),
        }
    }

    async fn ensure_session_cookies(&mut self) {
        if self.warmed {
            return;
        }
        for url in [SITE, ANN_PAGE] {
            match self
                .client
                .get(url)
                .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
                .header("Accept-Language", "en-IN,en-US;q=0.9,en;q=0.8")
                .header("Upgrade-Insecure-Requests", "1")
                .send()
                .await
            {
                Ok(resp) => {
                    info!(url, status = %resp.status(), "BSE session warmup response");
                }
                Err(err) => {
                    warn!(url, error = %err, "BSE session warmup failed");
                }
            }
            tokio::time::sleep(Duration::from_millis(350)).await;
        }
        self.warmed = true;
    }

    pub async fn fetch_day(&mut self, date: NaiveDate, index: &SymbolIndex) -> Result<BseDayResult> {
        self.ensure_session_cookies().await;

        let day = date.format("%Y%m%d").to_string();
        let fetched_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let mut collector = DayCollector::new();

        for page in 1..=80 {
            if page > 1 {
                tokio::time::sleep(self.pace).await;
            }
            let started = Instant::now();
            let response = match self
                .client
                .get(ENDPOINT)
                .header("Referer", ANN_PAGE)
                .header("Origin", "https://www.bseindia.com")
                .header("Accept", "application/json, text/plain, */*")
                .header("Accept-Language", "en-IN,en-US;q=0.9,en;q=0.8")
                .header("Sec-Fetch-Site", "same-site")
                .header("Sec-Fetch-Mode", "cors")
                .header("Sec-Fetch-Dest", "empty")
                .header("Cache-Control", "no-cache")
                .header("Pragma", "no-cache")
                .query(&[
                    ("pageno", page.to_string()),
                    ("strCat", "-1".into()),
                    ("strPrevDate", day.clone()),
                    ("strScrip", String::new()),
                    ("strSearch", "P".into()),
                    ("strToDate", day.clone()),
                    ("strType", "C".into()),
                    ("subcategory", "-1".into()),
                ])
                .send()
                .await
            {
                Ok(r) => r,
                Err(err) => {
                    if !collector.articles.is_empty() {
                        let msg = format!("BSE page {page} failed: {err}");
                        warn!(%date, page, kept = collector.articles.len(), distinct_ids = collector.seen_ids.len(), error = %err, "BSE later page failed; keeping rows without advancing cursor");
                        return Ok(collector.finish(false, false, Some(msg)));
                    }
                    return Err(err.into());
                }
            };

            let status = response.status();
            info!(%date, page, status = %status, elapsed_ms = started.elapsed().as_millis(), "BSE response");
            if matches!(status, reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::TOO_MANY_REQUESTS) {
                let err = response.error_for_status().unwrap_err();
                // Rebuild cookie jar + warmup state on block so stale cookies cannot linger.
                self.reset_client();
                if !collector.articles.is_empty() {
                    let msg = format!("BSE blocked mid-day on page {page}: HTTP {status}");
                    warn!(%date, page, %status, kept = collector.articles.len(), distinct_ids = collector.seen_ids.len(), "BSE blocked mid-day; keeping rows without advancing cursor");
                    return Ok(collector.finish(false, true, Some(msg)));
                }
                return Err(err.into());
            }

            let data: Page = match response.error_for_status() {
                Ok(r) => match r.json().await {
                    Ok(p) => p,
                    Err(err) => {
                        if !collector.articles.is_empty() {
                            let msg = format!("BSE page {page} JSON parse failed: {err}");
                            warn!(%date, page, kept = collector.articles.len(), distinct_ids = collector.seen_ids.len(), error = %err, "BSE JSON parse failed; keeping rows without advancing cursor");
                            return Ok(collector.finish(false, false, Some(msg)));
                        }
                        return Err(err.into());
                    }
                },
                Err(err) => {
                    if !collector.articles.is_empty() {
                        let msg = format!("BSE page {page} HTTP error: {err}");
                        warn!(%date, page, kept = collector.articles.len(), distinct_ids = collector.seen_ids.len(), error = %err, "BSE HTTP error; keeping rows without advancing cursor");
                        return Ok(collector.finish(false, false, Some(msg)));
                    }
                    return Err(err.into());
                }
            };

            let count = data.rows.len();
            let total = data.totals.first().map(|t| t.count);
            info!(%date, page, count, ?total, "BSE page received");
            match collector.ingest_page(data.rows, total, index, &fetched_at) {
                PageOutcome::Complete => {
                    let res = collector.finish(true, false, None);
                    info!(
                        %date,
                        pages = res.pages,
                        distinct_ids = res.distinct_ids,
                        reported_total = ?res.reported_total,
                        unmapped = res.unmapped,
                        accepted = res.articles.len(),
                        "BSE filings complete"
                    );
                    return Ok(res);
                }
                PageOutcome::Stalled(reason) => {
                    let res = collector.finish(false, false, Some(reason.clone()));
                    warn!(
                        %date,
                        pages = res.pages,
                        distinct_ids = res.distinct_ids,
                        reported_total = ?res.reported_total,
                        kept = res.articles.len(),
                        %reason,
                        "BSE day incomplete; cursor will not advance"
                    );
                    return Ok(res);
                }
                PageOutcome::Continue => {}
            }
        }
        let reason = format!(
            "BSE 80-page limit reached ({} distinct IDs of {:?})",
            collector.seen_ids.len(),
            collector.reported_total
        );
        let res = collector.finish(false, false, Some(reason.clone()));
        warn!(
            %date,
            distinct_ids = res.distinct_ids,
            reported_total = ?res.reported_total,
            kept = res.articles.len(),
            "BSE page limit reached; keeping rows without advancing cursor"
        );
        Ok(res)
    }
}

impl Filing {
    fn article(self, index: &SymbolIndex, fetched_at: &str) -> Option<NewArticle> {
        let code = self.scrip_cd.to_string();
        let symbol = index.by_bse_code(&code)?;
        let company = self.slongname.as_deref().unwrap_or(symbol);
        let description = self.newssub.as_deref().unwrap_or_default();
        let subject = description
            .split_once(&format!(" - {code} - "))
            .map(|(_, text)| text)
            .unwrap_or(description);
        let detail = self.headline.as_deref().unwrap_or_default();
        let category = self.categoryname.as_deref().unwrap_or("Announcement");
        let subject = if !detail.trim().is_empty()
            && (subject.trim().is_empty() || subject.starts_with("Announcement under Regulation"))
        {
            detail
        } else if subject.trim().is_empty() {
            category
        } else {
            subject
        };
        let subject = subject.replace("''", "'");
        let subject = subject.as_str();
        let title = format!("{company}: {}", truncate_chars(subject, 200));
        let (category, importance) = classify(
            &format!("{subject} {detail} {category}"),
            "BSE",
            "announcement",
        );
        let url = match self
            .attachmentname
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            Some(file) => format!("{SITE}xml-data/corpfiling/AttachLive/{}", file.trim()),
            None => format!("{SITE}corporates/ann.html?newsid={}", self.newsid),
        };
        let cleaned_detail = detail.trim();
        let summary = if cleaned_detail.is_empty() || cleaned_detail.eq_ignore_ascii_case(subject.trim()) {
            None
        } else {
            Some(truncate_chars(cleaned_detail, 500))
        };
        Some(NewArticle {
            symbol: Some(symbol.to_string()),
            isin: index.lookup_ids(symbol).0,
            bse_code: Some(code),
            source: "BSE".into(),
            url,
            title,
            category: category.into(),
            importance: importance.into(),
            summary,
            published_at: parse_nse_timestamp_utc(Some(&self.news_dt)),
            fetched_at: fetched_at.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::SymbolRecord;

    #[test]
    fn bse_maps_security_code_and_indian_timestamp() {
        let index = SymbolIndex::from_records(&[SymbolRecord {
            isin: "INE040H01021".into(),
            symbol: "SUZLON".into(),
            bse_symbol: Some("SUZLON".into()),
            bse_code: Some("532667".into()),
            company_name: "Suzlon Energy Limited".into(),
            exchange: "NSE+BSE".into(),
            updated_at: String::new(),
        }]);
        let data: Page = serde_json::from_str(
            r#"{
            "Table":[{"SCRIP_CD":532667,"NEWSID":"abc","NEWS_DT":"2026-11-23T14:22:11.267",
              "NEWSSUB":"Disclosure With Respect To Cyber Incident","ATTACHMENTNAME":"abc.pdf"}],
            "Table1":[{"ROWCNT":1}]
        }"#,
        )
        .unwrap();
        assert_eq!(data.totals[0].count, 1);
        let item = data
            .rows
            .into_iter()
            .next()
            .unwrap()
            .article(&index, "now")
            .unwrap();
        assert_eq!(item.symbol.as_deref(), Some("SUZLON"));
        assert_eq!(item.published_at, "2026-11-23T08:52:11Z");
        assert_eq!(item.category, "regulatory");
        assert!(item.url.ends_with("/abc.pdf"));
    }

    fn test_index() -> SymbolIndex {
        SymbolIndex::from_records(&[SymbolRecord {
            isin: "INE040H01021".into(),
            symbol: "SUZLON".into(),
            bse_symbol: Some("SUZLON".into()),
            bse_code: Some("532667".into()),
            company_name: "Suzlon Energy Limited".into(),
            exchange: "NSE+BSE".into(),
            updated_at: String::new(),
        }])
    }

    fn sample_filing(scrip_cd: u64, newsid: &str, file: &str) -> Filing {
        Filing {
            scrip_cd,
            newsid: newsid.into(),
            news_dt: "2026-11-23T14:22:11.267".into(),
            slongname: Some("Suzlon Energy Limited".into()),
            newssub: Some("Update".into()),
            headline: None,
            attachmentname: Some(file.into()),
            categoryname: Some("Announcement".into()),
        }
    }

    #[test]
    fn bse_distinct_ids_ignore_repeated_page() {
        let index = test_index();
        let mut collector = DayCollector::new();
        assert!(matches!(
            collector.ingest_page(vec![sample_filing(532667, "id-1", "a.pdf")], Some(2), &index, "now"),
            PageOutcome::Continue
        ));
        assert!(matches!(
            collector.ingest_page(vec![sample_filing(532667, "id-1", "a.pdf")], Some(2), &index, "now"),
            PageOutcome::Stalled(_)
        ));
        let res = collector.finish(false, false, Some("stalled".into()));
        assert!(!res.complete);
        assert_eq!(res.distinct_ids, 1);
        assert_eq!(res.articles.len(), 1);
    }

    #[test]
    fn bse_multi_page_complete_counts_unmapped_ids() {
        let index = test_index();
        let mut collector = DayCollector::new();
        assert!(matches!(
            collector.ingest_page(
                vec![
                    sample_filing(532667, "id-1", "a.pdf"),
                    sample_filing(999999, "id-2", "b.pdf"),
                ],
                Some(2),
                &index,
                "now"
            ),
            PageOutcome::Complete
        ));
        let res = collector.finish(true, false, None);
        assert!(res.complete);
        assert_eq!(res.distinct_ids, 2);
        assert_eq!(res.unmapped, 1);
        assert_eq!(res.articles.len(), 1);
    }

    #[test]
    fn bse_partial_day_preserves_rows_and_marks_incomplete() {
        let index = test_index();
        let mut collector = DayCollector::new();
        assert!(matches!(
            collector.ingest_page(vec![sample_filing(532667, "id-1", "a.pdf")], Some(2), &index, "now"),
            PageOutcome::Continue
        ));
        let res = collector.finish(false, true, Some("HTTP 403".into()));
        assert!(!res.complete);
        assert!(res.blocked);
        assert_eq!(res.articles.len(), 1);
        assert_eq!(res.error.as_deref(), Some("HTTP 403"));
    }
}
