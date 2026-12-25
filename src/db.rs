use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use rusqlite::{params, params_from_iter, types::Value, Connection};

use crate::models::{ExistingArticleRef, NewArticle, NewsRecord, SymbolRecord};

const SCHEMA_SQL: &str = include_str!("../schema.sql");

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
    db_path: String,
}

#[derive(Debug, Clone, Default)]
pub struct NewsFilter<'a> {
    pub symbol: Option<&'a str>,
    pub isin: Option<&'a str>,
    pub bse_code: Option<&'a str>,
    pub source: Option<&'a str>,
    pub category: Option<&'a str>,
    pub importance: Option<&'a str>,
    pub since: Option<&'a str>,
    pub sort: Option<&'a str>,  // "latest" (default), "oldest", "importance", "category"
    pub order: Option<&'a str>, // "desc" (default) or "asc"
    pub limit: usize,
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

        // Run base schema for tables that don't exist yet (indexes on new columns run after migration)
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS symbols (
                isin TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                bse_symbol TEXT,
                bse_code TEXT,
                company_name TEXT NOT NULL,
                exchange TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS news (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                symbol TEXT,
                isin TEXT,
                bse_code TEXT,
                source TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'general',
                importance TEXT NOT NULL DEFAULT 'normal',
                title TEXT NOT NULL,
                summary TEXT,
                published_at TEXT NOT NULL,
                fetched_at TEXT NOT NULL
            );",
        )
        .context("failed to create base SQLite tables")?;

        // Safe idempotent column migrations for existing databases (preserves all existing rows)
        for stmt in [
            "ALTER TABLE news ADD COLUMN isin TEXT;",
            "ALTER TABLE news ADD COLUMN bse_code TEXT;",
            "ALTER TABLE news ADD COLUMN category TEXT NOT NULL DEFAULT 'general';",
            "ALTER TABLE news ADD COLUMN importance TEXT NOT NULL DEFAULT 'normal';",
        ] {
            let _ = conn.execute(stmt, []);
        }

        conn.execute_batch(SCHEMA_SQL)
            .context("failed to initialize SQLite schema and indexes")?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            db_path: db_path.to_string(),
        })
    }

    pub fn count_rows(&self) -> Result<i64> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM news", [], |row| row.get(0))?;
        Ok(count)
    }

    pub fn count_symbols(&self) -> Result<i64> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM symbols", [], |row| row.get(0))?;
        Ok(count)
    }

    /// Returns total on-disk SQLite size (db + -wal + -shm) in bytes.
    pub fn size_bytes(&self) -> u64 {
        if self.db_path == ":memory:" {
            return 0;
        }
        let mut total = 0u64;
        for suffix in ["", "-wal", "-shm"] {
            let path = format!("{}{suffix}", self.db_path);
            if let Ok(meta) = std::fs::metadata(&path) {
                total += meta.len();
            }
        }
        total
    }

    pub fn upsert_symbols(&self, symbols: &[SymbolRecord]) -> Result<usize> {
        if symbols.is_empty() {
            return Ok(0);
        }
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;
        let mut upserted = 0usize;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO symbols (isin, symbol, bse_symbol, bse_code, company_name, exchange, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(isin) DO UPDATE SET
                    symbol = excluded.symbol,
                    bse_symbol = excluded.bse_symbol,
                    bse_code = excluded.bse_code,
                    company_name = excluded.company_name,
                    exchange = excluded.exchange,
                    updated_at = excluded.updated_at",
            )?;
            for s in symbols {
                upserted += stmt.execute(params![
                    s.isin,
                    s.symbol,
                    s.bse_symbol,
                    s.bse_code,
                    s.company_name,
                    s.exchange,
                    s.updated_at,
                ])?;
            }
        }
        tx.commit()?;
        Ok(upserted)
    }

    pub fn load_all_symbols(&self) -> Result<Vec<SymbolRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT isin, symbol, bse_symbol, bse_code, company_name, exchange, updated_at
             FROM symbols ORDER BY symbol ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(SymbolRecord {
                    isin: row.get(0)?,
                    symbol: row.get(1)?,
                    bse_symbol: row.get(2)?,
                    bse_code: row.get(3)?,
                    company_name: row.get(4)?,
                    exchange: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn search_symbols(&self, query: Option<&str>, limit: usize) -> Result<Vec<SymbolRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let rows = if let Some(q) = query.map(str::trim).filter(|s| !s.is_empty()) {
            let pattern = format!("%{}%", q.to_uppercase());
            let mut stmt = conn.prepare(
                "SELECT isin, symbol, bse_symbol, bse_code, company_name, exchange, updated_at
                 FROM symbols
                 WHERE UPPER(symbol) LIKE ?1
                    OR UPPER(COALESCE(bse_symbol, '')) LIKE ?1
                    OR UPPER(COALESCE(bse_code, '')) LIKE ?1
                    OR UPPER(isin) LIKE ?1
                    OR UPPER(company_name) LIKE ?1
                 ORDER BY CASE WHEN UPPER(symbol) = ?2 THEN 0 ELSE 1 END, symbol ASC
                 LIMIT ?3",
            )?;
            let exact = q.to_uppercase();
            let collected = stmt
                .query_map(params![pattern, exact, limit as i64], |row| {
                    Ok(SymbolRecord {
                        isin: row.get(0)?,
                        symbol: row.get(1)?,
                        bse_symbol: row.get(2)?,
                        bse_code: row.get(3)?,
                        company_name: row.get(4)?,
                        exchange: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collected
        } else {
            let mut stmt = conn.prepare(
                "SELECT isin, symbol, bse_symbol, bse_code, company_name, exchange, updated_at
                 FROM symbols
                 ORDER BY symbol ASC
                 LIMIT ?1",
            )?;
            let collected = stmt
                .query_map(params![limit as i64], |row| {
                    Ok(SymbolRecord {
                        isin: row.get(0)?,
                        symbol: row.get(1)?,
                        bse_symbol: row.get(2)?,
                        bse_code: row.get(3)?,
                        company_name: row.get(4)?,
                        exchange: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            collected
        };
        Ok(rows)
    }

    pub fn recent_for_dedup(&self, days: i64) -> Result<Vec<ExistingArticleRef>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let window = format!("-{days} days");
        let mut stmt = conn.prepare(
            "SELECT url, symbol, isin, category, title, summary, source, published_at
             FROM news
             WHERE published_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?1)",
        )?;
        let rows = stmt
            .query_map(params![window], |row| {
                Ok(ExistingArticleRef {
                    url: row.get(0)?,
                    symbol: row.get(1)?,
                    isin: row.get(2)?,
                    category: row.get(3)?,
                    title: row.get(4)?,
                    summary: row.get(5)?,
                    source: row.get(6)?,
                    published_at: row.get(7)?,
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
                    url, symbol, isin, bse_code, source, category, importance,
                    title, summary, published_at, fetched_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;

            for art in articles {
                let changed = stmt.execute(params![
                    art.url,
                    art.symbol,
                    art.isin,
                    art.bse_code,
                    art.source,
                    art.category,
                    art.importance,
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

    pub fn query_news(&self, filter: &NewsFilter<'_>) -> Result<Vec<NewsRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");

        let mut sql = String::from(
            "SELECT id, url, symbol, isin, bse_code, source, category, importance,
                    title, summary, published_at, fetched_at
             FROM news WHERE 1=1",
        );
        let mut values: Vec<Value> = Vec::new();

        if let Some(sym) = filter.symbol.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND symbol = ?");
            values.push(Value::Text(sym.to_uppercase()));
        }

        if let Some(isin) = filter.isin.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND isin = ?");
            values.push(Value::Text(isin.to_uppercase()));
        }

        if let Some(bse_code) = filter.bse_code.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND bse_code = ?");
            values.push(Value::Text(bse_code.to_string()));
        }

        if let Some(src) = filter.source.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND LOWER(source) = LOWER(?)");
            values.push(Value::Text(src.to_string()));
        }

        if let Some(cat) = filter.category.map(str::trim).filter(|s| !s.is_empty()) {
            match cat.to_ascii_lowercase().as_str() {
                "emergency" => {
                    sql.push_str(" AND LOWER(category) = 'regulatory'");
                }
                "normal" => {
                    sql.push_str(" AND LOWER(importance) = 'normal'");
                }
                "important" => {
                    sql.push_str(" AND LOWER(importance) = 'important'");
                }
                "corporate_action" => {
                    sql.push_str(" AND LOWER(category) IN ('corporate_action', 'dividend')");
                }
                other => {
                    sql.push_str(" AND LOWER(category) = ?");
                    values.push(Value::Text(other.to_string()));
                }
            }
        }

        if let Some(imp) = filter.importance.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND LOWER(importance) = LOWER(?)");
            values.push(Value::Text(imp.to_string()));
        }

        if let Some(since_ts) = filter.since.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" AND published_at >= ?");
            values.push(Value::Text(since_ts.to_string()));
        }

        let dir = if filter
            .order
            .map(|o| o.eq_ignore_ascii_case("asc"))
            .unwrap_or(false)
        {
            "ASC"
        } else {
            "DESC"
        };

        let order_clause = match filter.sort.map(|s| s.to_ascii_lowercase()).as_deref() {
            Some("oldest") => "ORDER BY published_at ASC".to_string(),
            Some("importance") => format!(
                "ORDER BY CASE LOWER(importance) WHEN 'important' THEN 0 ELSE 1 END ASC, published_at {dir}"
            ),
            Some("category") => format!(
                "ORDER BY LOWER(category) ASC, published_at {dir}"
            ),
            _ => format!("ORDER BY published_at {dir}"),
        };

        sql.push_str(&format!(" {order_clause} LIMIT ?"));
        values.push(Value::Integer(filter.limit as i64));

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params_from_iter(values), |row| {
                Ok(NewsRecord {
                    id: row.get(0)?,
                    url: row.get(1)?,
                    symbol: row.get(2)?,
                    isin: row.get(3)?,
                    bse_code: row.get(4)?,
                    source: row.get(5)?,
                    category: row.get(6)?,
                    importance: row.get(7)?,
                    title: row.get(8)?,
                    summary: row.get(9)?,
                    published_at: row.get(10)?,
                    fetched_at: row.get(11)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_article(url: &str, symbol: Option<&str>, isin: Option<&str>, importance: &str, published_at: &str) -> NewArticle {
        NewArticle {
            url: url.to_string(),
            symbol: symbol.map(str::to_string),
            isin: isin.map(str::to_string),
            bse_code: Some("532540".to_string()),
            source: "NSE".to_string(),
            category: "earnings".to_string(),
            importance: importance.to_string(),
            title: "Sample Title".to_string(),
            summary: Some("Sample Summary".to_string()),
            published_at: published_at.to_string(),
            fetched_at: "2026-12-23T10:00:00Z".to_string(),
        }
    }

    #[test]
    fn test_symbols_upsert_and_news_filters() {
        let db = Database::open(":memory:").unwrap();
        db.upsert_symbols(&[SymbolRecord {
            isin: "INE467B01029".to_string(),
            symbol: "TCS".to_string(),
            bse_symbol: Some("TCS".to_string()),
            bse_code: Some("532540".to_string()),
            company_name: "Tata Consultancy Services Limited".to_string(),
            exchange: "NSE+BSE".to_string(),
            updated_at: "2026-12-25T04:00:00Z".to_string(),
        }])
        .unwrap();
        assert_eq!(db.count_symbols().unwrap(), 1);
        assert_eq!(db.search_symbols(Some("532540"), 10).unwrap().len(), 1);

        let batch = vec![
            sample_article("https://example.com/1", Some("TCS"), Some("INE467B01029"), "important", "2026-12-23T09:00:00Z"),
            sample_article("https://example.com/2", None, None, "normal", "2026-12-23T11:00:00Z"),
        ];
        assert_eq!(db.insert_batch(&batch).unwrap(), 2);

        let imp = db
            .query_news(&NewsFilter {
                importance: Some("important"),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(imp.len(), 1);
        assert_eq!(imp[0].isin.as_deref(), Some("INE467B01029"));
    }
}
