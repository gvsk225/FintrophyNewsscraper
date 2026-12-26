//! SEBI DRHP/RHP filings collector and deterministic zero-LLM IPO digest compiler.

use std::time::Duration;

use chrono::Utc;
use regex::Regex;
use reqwest::Client;
use tracing::{info, warn};

use crate::models::{truncate_chars, IpoDigestRecord, IpoFilingRecord, NewArticle};

const SEBI_FILINGS_URLS: &[(&str, &str)] = &[
    (
        "DRHP",
        "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=3&ssid=15&smid=10",
    ),
    (
        "RHP",
        "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=3&ssid=15&smid=11",
    ),
];

pub struct IpoScraper {
    client: Client,
    row_re: Regex,
    cell_re: Regex,
    link_re: Regex,
    tag_re: Regex,
    strip_suffix_re: Regex,
}

impl IpoScraper {
    pub fn new(timeout_secs: u64, user_agent: &str) -> anyhow::Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(timeout_secs.max(15)))
            .user_agent(user_agent)
            .build()?;
        Ok(Self {
            client,
            row_re: Regex::new(r"(?is)<tr[^>]*>(.*?)</tr>")?,
            cell_re: Regex::new(r"(?is)<td[^>]*>(.*?)</td>")?,
            link_re: Regex::new(r#"(?is)<a[^>]*href=["']([^"']+)["'][^>]*>(.*?)</a>"#)?,
            tag_re: Regex::new(r"(?is)<[^>]+>")?,
            strip_suffix_re: Regex::new(
                r"(?i)\s*[-–—]\s*(drhp|udrhp|rhp|addendum|corrigendum|final prospectus|prospectus).*$",
            )?,
        })
    }

    fn clean_html(&self, raw: &str) -> String {
        let no_tags = self.tag_re.replace_all(raw, " ");
        let decoded = html_escape::decode_html_entities(&no_tags);
        decoded.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    pub async fn fetch_sebi_filings(&self) -> (Vec<IpoFilingRecord>, Vec<IpoDigestRecord>) {
        let now_iso = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let mut filings = Vec::new();
        let mut digests = Vec::new();

        for (default_type, url) in SEBI_FILINGS_URLS {
            let body = match self.client.get(*url).send().await {
                Ok(resp) if resp.status().is_success() => match resp.text().await {
                    Ok(text) => text,
                    Err(err) => {
                        warn!(error = %err, url, "failed reading SEBI filings body");
                        continue;
                    }
                },
                Ok(resp) => {
                    warn!(status = %resp.status(), url, "SEBI filings page returned non-200");
                    continue;
                }
                Err(err) => {
                    warn!(error = %err, url, "SEBI filings request failed");
                    continue;
                }
            };

            let mut count_for_page = 0usize;
            for cap in self.row_re.captures_iter(&body) {
                if count_for_page >= 40 {
                    break;
                }
                let row_html = &cap[1];
                let cells: Vec<&str> = self
                    .cell_re
                    .captures_iter(row_html)
                    .map(|c| c.get(1).map(|m| m.as_str()).unwrap_or(""))
                    .collect();
                if cells.len() < 2 {
                    continue;
                }
                let raw_date = self.clean_html(cells[0]);
                let title_cell = cells[1];
                let (href, raw_title) = match self.link_re.captures(title_cell) {
                    Some(lc) => {
                        let raw_href = lc.get(1).map(|m| m.as_str().trim()).unwrap_or("");
                        let abs_url = if raw_href.starts_with('/') {
                            format!("https://www.sebi.gov.in{raw_href}")
                        } else if raw_href.starts_with("http") {
                            raw_href.to_string()
                        } else {
                            String::new()
                        };
                        let txt = self.clean_html(lc.get(2).map(|m| m.as_str()).unwrap_or(""));
                        (if abs_url.is_empty() { None } else { Some(abs_url) }, txt)
                    }
                    None => (None, self.clean_html(title_cell)),
                };

                if raw_title.len() < 6 {
                    continue;
                }
                let tl = raw_title.to_lowercase();
                let filing_type = if tl.contains("addendum") {
                    "ADDENDUM"
                } else if tl.contains("corrigendum") {
                    "CORRIGENDUM"
                } else if tl.contains("udrhp") || tl.contains("updated draft") {
                    "UDRHP"
                } else if tl.contains("drhp") || tl.contains("draft red herring") {
                    "DRHP"
                } else if tl.contains("red herring") || tl.contains(" rhp") || tl.starts_with("rhp ") || tl.contains("-rhp") {
                    "RHP"
                } else if tl.contains("prospectus") {
                    "PROSPECTUS"
                } else {
                    *default_type
                };
                let company = self
                    .strip_suffix_re
                    .replace(&raw_title, "")
                    .trim()
                    .to_string();
                let company_clean = if company.is_empty() {
                    truncate_chars(&raw_title, 100)
                } else {
                    truncate_chars(&company, 100)
                };
                let board = if tl.contains("sme") { "SME" } else { "MAINBOARD" };
                let slug: String = company_clean
                    .to_lowercase()
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                    .collect::<String>()
                    .split('-')
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
                    .join("-");
                let id = format!(
                    "sebi:{}:{}:{}",
                    filing_type.to_lowercase(),
                    raw_date.replace(' ', ""),
                    truncate_chars(&slug, 48)
                );
                let title_trunc = truncate_chars(&raw_title, 220);

                filings.push(IpoFilingRecord {
                    id: id.clone(),
                    company_name: company_clean.clone(),
                    filing_type: filing_type.to_string(),
                    filed_date: if raw_date.is_empty() {
                        None
                    } else {
                        Some(raw_date.clone())
                    },
                    title: title_trunc.clone(),
                    url: href.clone(),
                    board: board.to_string(),
                    fetched_at: now_iso.clone(),
                });

                digests.push(IpoDigestRecord {
                    id: format!("digest:{id}"),
                    digest_type: "SEBI_FILING".to_string(),
                    event_date: today.clone(),
                    title: format!("{company_clean} — {filing_type} filed"),
                    summary: title_trunc,
                    canonical_slug: Some(slug),
                    company_name: Some(company_clean),
                    board: Some(board.to_string()),
                    metrics: serde_json::json!({ "filing_type": filing_type, "raw_date": raw_date }),
                    source_url: href,
                    created_at: now_iso.clone(),
                });
                count_for_page += 1;
            }
        }

        info!(
            filings = filings.len(),
            digests = digests.len(),
            "SEBI IPO filings sweep complete"
        );
        (filings, digests)
    }
}

/// Deterministic zero-LLM digest extractor from newly scraped news articles mentioning IPO events.
pub fn extract_ipo_digests_from_articles(articles: &[NewArticle]) -> Vec<IpoDigestRecord> {
    let now_iso = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let mut out = Vec::new();
    for a in articles {
        let lower = format!("{} {}", a.title, a.summary.as_deref().unwrap_or("")).to_lowercase();
        let is_ipo = lower.contains(" ipo")
            || lower.starts_with("ipo ")
            || lower.contains("drhp")
            || lower.contains("rhp")
            || lower.contains("lock-in")
            || lower.contains("allotment")
            || lower.contains("anchor book")
            || lower.contains("listing debut");
        if !is_ipo {
            continue;
        }
        let digest_type = if lower.contains("lock-in") {
            "LOCKIN_ENDS"
        } else if lower.contains("allotment") {
            "ALLOTMENT"
        } else if lower.contains("subscription") || lower.contains("subscribed") {
            "BOOK_AT_CLOSE"
        } else if lower.contains("lists ") || lower.contains("listing") || lower.contains("debut") {
            "LISTING_DAY"
        } else if lower.contains("drhp") || lower.contains("rhp") {
            "SEBI_FILING"
        } else {
            "NEWS"
        };
        let event_date = a
            .published_at
            .get(0..10)
            .unwrap_or("2026-01-01")
            .to_string();
        let id = format!(
            "news:{}:{}",
            event_date,
            a.url
                .chars()
                .rev()
                .take(28)
                .collect::<String>()
                .chars()
                .rev()
                .filter(|c| c.is_ascii_alphanumeric())
                .collect::<String>()
        );
        out.push(IpoDigestRecord {
            id,
            digest_type: digest_type.to_string(),
            event_date,
            title: truncate_chars(&a.title, 180),
            summary: truncate_chars(a.summary.as_deref().unwrap_or(&a.title), 320),
            canonical_slug: a.symbol.as_ref().map(|s| s.to_lowercase()),
            company_name: a.symbol.clone(),
            board: if lower.contains("sme") {
                Some("SME".to_string())
            } else {
                None
            },
            metrics: serde_json::json!({ "source": a.source }),
            source_url: Some(a.url.clone()),
            created_at: now_iso.clone(),
        });
    }
    out
}
