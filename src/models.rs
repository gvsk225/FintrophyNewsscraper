use serde::Serialize;

/// Record returned by GET /news (matches schema.sql columns).
#[derive(Debug, Clone, Serialize)]
pub struct NewsRecord {
    pub id: i64,
    pub url: String,
    pub symbol: Option<String>,
    pub source: String,
    pub title: String,
    pub summary: Option<String>,
    pub published_at: String,
    pub fetched_at: String,
}

/// Candidate article produced by scrapers prior to deduplication & DB insertion.
#[derive(Debug, Clone)]
pub struct NewArticle {
    pub url: String,
    pub symbol: Option<String>,
    pub source: String,
    pub title: String,
    pub summary: Option<String>,
    pub published_at: String, // ISO-8601 UTC: YYYY-MM-DDTHH:MM:SSZ
    pub fetched_at: String,   // ISO-8601 UTC: YYYY-MM-DDTHH:MM:SSZ
}

/// Lightweight projection of existing DB rows used for cross-feed deduplication.
#[derive(Debug, Clone)]
pub struct ExistingArticleRef {
    pub symbol: Option<String>,
    pub title: String,
    #[allow(dead_code)]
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
