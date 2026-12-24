use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use rusqlite::{params, params_from_iter, types::Value, Connection};

use crate::models::{ExistingArticleRef, NewArticle, NewsRecord};

const SCHEMA_SQL: &str = include_str!("../schema.sql");

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
}

impl Database {
    pub fn open(db_path: &str) -> Result<Self> {
        if db_path != ":memory:" {
            if let Some(parent) = Path::new(db_path).parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("failed to create DB parent directory: {}", parent.display())
                    })?;
                }
            }
        }

        let conn = Connection::open(db_path)
            .with_context(|| format!("failed to open SQLite DB at {db_path}"))?;

        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -8000;",
        )
        .context("failed to apply SQLite startup pragmas")?;

        conn.execute_batch(SCHEMA_SQL)
            .context("failed to initialize SQLite schema")?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn count_rows(&self) -> Result<i64> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM news", [], |row| row.get(0))?;
        Ok(count)
    }

    pub fn recent_for_dedup(&self, days: i64) -> Result<Vec<ExistingArticleRef>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let window = format!("-{days} days");
        let mut stmt = conn.prepare(
            "SELECT symbol, title, source, published_at
             FROM news
             WHERE published_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?1)",
        )?;
        let rows = stmt
            .query_map(params![window], |row| {
                Ok(ExistingArticleRef {
                    symbol: row.get(0)?,
                    title: row.get(1)?,
                    source: row.get(2)?,
                    published_at: row.get(3)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn insert_batch(&self, articles: &[NewArticle]) -> Result<usize> {
        if articles.is_empty() {
            return Ok(0);
        }

        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;
        let mut inserted = 0usize;

        {
            let mut stmt = tx.prepare_cached(
                "INSERT OR IGNORE INTO news (
                    url, symbol, source, title, summary, published_at, fetched_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?;

            for art in articles {
                let changed = stmt.execute(params![
                    art.url,
                    art.symbol,
                    art.source,
                    art.title,
                    art.summary,
                    art.published_at,
                    art.fetched_at,
                ])?;
                inserted += changed;
            }
        }

        tx.commit()?;
        Ok(inserted)
    }

    pub fn query_news(
        &self,
        symbol: Option<&str>,
        source: Option<&str>,
        since: Option<&str>,
        limit: usize,
    ) -> Result<Vec<NewsRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");

        let mut sql = String::from(
            "SELECT id, url, symbol, source, title, summary, published_at, fetched_at
             FROM news WHERE 1=1",
        );
        let mut values: Vec<Value> = Vec::new();

        if let Some(sym) = symbol {
            let clean = sym.trim().to_uppercase();
            if !clean.is_empty() {
                sql.push_str(" AND symbol = ?");
                values.push(Value::Text(clean));
            }
        }

        if let Some(src) = source {
            let clean = src.trim();
            if !clean.is_empty() {
                sql.push_str(" AND LOWER(source) = LOWER(?)");
                values.push(Value::Text(clean.to_string()));
            }
        }

        if let Some(since_ts) = since {
            let clean = since_ts.trim();
            if !clean.is_empty() {
                sql.push_str(" AND published_at >= ?");
                values.push(Value::Text(clean.to_string()));
            }
        }

        sql.push_str(" ORDER BY published_at DESC LIMIT ?");
        values.push(Value::Integer(limit as i64));

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params_from_iter(values), |row| {
                Ok(NewsRecord {
                    id: row.get(0)?,
                    url: row.get(1)?,
                    symbol: row.get(2)?,
                    source: row.get(3)?,
                    title: row.get(4)?,
                    summary: row.get(5)?,
                    published_at: row.get(6)?,
                    fetched_at: row.get(7)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_article(url: &str, symbol: Option<&str>, source: &str, published_at: &str) -> NewArticle {
        NewArticle {
            url: url.to_string(),
            symbol: symbol.map(str::to_string),
            source: source.to_string(),
            title: "Sample Title".to_string(),
            summary: Some("Sample Summary".to_string()),
            published_at: published_at.to_string(),
            fetched_at: "2026-12-23T10:00:00Z".to_string(),
        }
    }

    #[test]
    fn test_insert_ignore_and_query_filters() {
        let db = Database::open(":memory:").unwrap();
        let batch = vec![
            sample_article("https://example.com/1", Some("TCS"), "NSE", "2026-12-23T09:00:00Z"),
            sample_article("https://example.com/1", Some("TCS"), "NSE", "2026-12-23T09:00:00Z"),
            sample_article("https://example.com/2", Some("INFY"), "Moneycontrol", "2026-12-23T10:00:00Z"),
            sample_article("https://example.com/3", None, "LiveMint", "2026-12-23T11:00:00Z"),
        ];

        let inserted = db.insert_batch(&batch).unwrap();
        assert_eq!(inserted, 3);
        assert_eq!(db.count_rows().unwrap(), 3);

        let all = db.query_news(None, None, None, 10).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].url, "https://example.com/3"); // DESC order

        let tcs = db.query_news(Some("tcs"), None, None, 10).unwrap();
        assert_eq!(tcs.len(), 1);
        assert_eq!(tcs[0].symbol.as_deref(), Some("TCS"));

        let mc = db.query_news(None, Some("moneycontrol"), None, 10).unwrap();
        assert_eq!(mc.len(), 1);

        let since = db.query_news(None, None, Some("2026-12-23T10:00:00Z"), 10).unwrap();
        assert_eq!(since.len(), 2);
    }
}
