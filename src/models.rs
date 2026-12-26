use serde::Serialize;

/// Record returned by GET /news (full mode).
#[derive(Debug, Clone, Serialize)]
pub struct NewsRecord {
    pub id: i64,
    pub url: String,
    pub symbol: Option<String>,
    pub isin: Option<String>,
    pub bse_code: Option<String>,
    pub source: String,
    pub category: String,
    pub importance: String,
    pub title: String,
    pub summary: Option<String>,
    pub published_at: String,
    pub fetched_at: String,
}

/// Concise one-line record returned by GET /news?format=compact.
#[derive(Debug, Clone, Serialize)]
pub struct CompactNewsRecord {
    pub symbol: Option<String>,
    pub isin: Option<String>,
    pub bse_code: Option<String>,
    pub source: String,
    pub category: String,
    pub importance: String,
    pub line: String,
    pub url: String,
    pub published_at: String,
}

/// Unified NSE + BSE equity symbol collated by ISIN from FYERS Symbol Master.
#[derive(Debug, Clone, Serialize)]
pub struct SymbolRecord {
    pub isin: String,
    pub symbol: String,
    pub bse_symbol: Option<String>,
    pub bse_code: Option<String>,
    pub company_name: String,
    pub exchange: String,
    pub updated_at: String,
}

/// Durable per-source scrape health exposed by GET /health.
#[derive(Debug, Clone, Serialize)]
pub struct SourceStatus {
    pub source: String,
    pub last_attempt_at: Option<String>,
    pub last_success_at: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_failures: i64,
    pub latest_published_at: Option<String>,
    pub rows_last_cycle: i64,
}

/// Deterministic IPO daily digest card stored in OCI SQLite.
#[derive(Debug, Clone, Serialize)]
pub struct IpoDigestRecord {
    pub id: String,
    pub digest_type: String,
    pub event_date: String,
    pub title: String,
    pub summary: String,
    pub canonical_slug: Option<String>,
    pub company_name: Option<String>,
    pub board: Option<String>,
    pub metrics: serde_json::Value,
    pub source_url: Option<String>,
    pub created_at: String,
}

/// Tracked SEBI rule change entry stored in OCI SQLite.
#[derive(Debug, Clone, Serialize)]
pub struct IpoRuleRecord {
    pub id: String,
    pub title: String,
    pub stage: String,
    pub announced_date: Option<String>,
    pub effective_date: Option<String>,
    pub category: String,
    pub summary: String,
    pub source_url: Option<String>,
    pub changes: serde_json::Value,
    pub updated_at: String,
}

/// SEBI DRHP/UDRHP/RHP/Prospectus filing record stored in OCI SQLite.
#[derive(Debug, Clone, Serialize)]
pub struct IpoFilingRecord {
    pub id: String,
    pub company_name: String,
    pub filing_type: String,
    pub filed_date: Option<String>,
    pub title: String,
    pub url: Option<String>,
    pub board: String,
    pub fetched_at: String,
}

/// Candidate article produced by scrapers prior to deduplication & DB insertion.
#[derive(Debug, Clone)]
pub struct NewArticle {
    pub url: String,
    pub symbol: Option<String>,
    pub isin: Option<String>,
    pub bse_code: Option<String>,
    pub source: String,
    pub category: String,
    pub importance: String,
    pub title: String,
    pub summary: Option<String>,
    pub published_at: String, // ISO-8601 UTC: YYYY-MM-DDTHH:MM:SSZ
    pub fetched_at: String,   // ISO-8601 UTC: YYYY-MM-DDTHH:MM:SSZ
}

/// Lightweight projection of existing DB rows used for 6-stage cross-feed deduplication.
#[derive(Debug, Clone)]
pub struct ExistingArticleRef {
    pub url: String,
    pub symbol: Option<String>,
    pub isin: Option<String>,
    pub category: String,
    pub title: String,
    pub summary: Option<String>,
    pub source: String,
    pub published_at: String,
}

/// Safely truncates a string to at most `max_chars` Unicode scalar values.
pub fn truncate_chars(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    match trimmed.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => trimmed[..byte_idx].trim_end().to_string(),
        None => trimmed.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_chars_ascii_and_unicode() {
        assert_eq!(truncate_chars("hello world", 5), "hello");
        assert_eq!(truncate_chars("short", 10), "short");
        assert_eq!(truncate_chars("₹100 crore profit", 4), "₹100");
    }
}
