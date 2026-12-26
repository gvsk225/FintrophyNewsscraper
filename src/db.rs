use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use rusqlite::{params, params_from_iter, types::Value, Connection, OptionalExtension};

use crate::models::{
    ExistingArticleRef, IpoDigestRecord, IpoFilingRecord, IpoRuleRecord, NewArticle, NewsRecord,
    SourceStatus, SymbolRecord,
};

const SCHEMA_SQL: &str = include_str!("../schema.sql");

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
    db_path: String,
}

#[derive(Debug, Clone)]
pub struct SourceHealthUpdate {
    pub source: String,
    pub attempted_at: String,
    pub succeeded: bool,
    pub error: Option<String>,
    pub rows_last_cycle: usize,
    pub latest_published_at: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct NewsFilter<'a> {
    pub symbol: Option<&'a str>,
    pub symbols: Option<&'a str>,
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

    pub fn recent_for_dedup(
        &self,
        days: i64,
        ranges: &[(chrono::NaiveDate, chrono::NaiveDate)],
    ) -> Result<Vec<ExistingArticleRef>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut sql = String::from(
            "SELECT url, symbol, isin, category, title, summary, source, published_at
             FROM news
             WHERE published_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?)",
        );
        let mut values = vec![format!("-{days} days")];
        // Include the surrounding dates for historical filings without loading the full archive.
        for &(start, end) in ranges {
            sql.push_str(" OR (published_at >= ? AND published_at < ?)");
            values.push((start - chrono::Duration::days(2)).to_string());
            values.push((end + chrono::Duration::days(2)).to_string());
        }
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params_from_iter(values), |row| {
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

    pub fn progress(&self, feed: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        Ok(conn.query_row(
            "SELECT cursor FROM scrape_progress WHERE feed = ?1",
            [feed],
            |row| row.get(0),
        ).optional()?)
    }

    #[cfg(test)]
    pub fn insert_batch(&self, articles: &[NewArticle]) -> Result<usize> {
        self.insert_with_progress(articles, &[]).map(|(count, _)| count)
    }

    pub fn insert_with_progress(
        &self,
        articles: &[NewArticle],
        progress: &[(&str, String)],
    ) -> Result<(usize, usize)> {
        if articles.is_empty() && progress.is_empty() {
            return Ok((0, 0));
        }

        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;
        let mut inserted = 0usize;
        let mut important = 0usize;

        {
            let mut stmt = tx.prepare_cached(
                "INSERT OR IGNORE INTO news (
                    url, symbol, isin, bse_code, source, category, importance,
                    title, summary, published_at, fetched_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;

            for art in articles {
                // Store only headline + URL in SQLite when summary duplicates title (reduces DB size)
                let stored_summary = art
                    .summary
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case(art.title.trim()));

                let changed = stmt.execute(params![
                    art.url,
                    art.symbol,
                    art.isin,
                    art.bse_code,
                    art.source,
                    art.category,
                    art.importance,
                    art.title,
                    stored_summary,
                    art.published_at,
                    art.fetched_at,
                ])?;
                inserted += changed;
                if art.importance == "important" {
                    important += changed;
                }
                tracing::debug!(
                    source = %art.source, symbol = ?art.symbol, published = %art.published_at,
                    category = %art.category, importance = %art.importance, inserted = changed > 0,
                    title = %art.title, "article storage result"
                );
            }
        }

        for (feed, cursor) in progress {
            tx.execute(
                "INSERT INTO scrape_progress (feed, cursor) VALUES (?1, ?2)
                 ON CONFLICT(feed) DO UPDATE SET cursor = excluded.cursor",
                params![feed, cursor],
            )?;
        }
        tx.commit()?;
        Ok((inserted, important))
    }

    pub fn latest_published_at(&self) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        Ok(conn
            .query_row("SELECT MAX(published_at) FROM news", [], |row| row.get(0))
            .optional()?
            .flatten())
    }

    pub fn latest_published_by_bucket(&self) -> Result<std::collections::HashMap<String, String>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut out = std::collections::HashMap::new();
        for (bucket, cond) in [
            ("NSE", "source LIKE 'NSE%'"),
            ("BSE", "source = 'BSE'"),
            ("RSS", "source NOT LIKE 'NSE%' AND source <> 'BSE'"),
        ] {
            let sql = format!("SELECT MAX(published_at) FROM news WHERE {cond}");
            if let Some(ts) = conn
                .query_row(&sql, [], |r| r.get::<_, Option<String>>(0))
                .optional()?
                .flatten()
            {
                out.insert(bucket.to_string(), ts);
            }
        }
        Ok(out)
    }

    pub fn record_source_statuses(&self, updates: &[SourceHealthUpdate]) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().expect("sqlite mutex poisoned");
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO source_status (
                    source, last_attempt_at, last_success_at, last_error,
                    consecutive_failures, latest_published_at, rows_last_cycle
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(source) DO UPDATE SET
                    last_attempt_at = excluded.last_attempt_at,
                    last_success_at = CASE WHEN ?8 = 1 THEN excluded.last_attempt_at ELSE source_status.last_success_at END,
                    last_error = excluded.last_error,
                    consecutive_failures = CASE WHEN ?8 = 1 THEN 0 ELSE source_status.consecutive_failures + 1 END,
                    latest_published_at = CASE
                        WHEN excluded.latest_published_at IS NOT NULL
                             AND (source_status.latest_published_at IS NULL OR excluded.latest_published_at > source_status.latest_published_at)
                        THEN excluded.latest_published_at
                        ELSE source_status.latest_published_at
                    END,
                    rows_last_cycle = excluded.rows_last_cycle",
            )?;
            for u in updates {
                let ok_flag: i64 = if u.succeeded { 1 } else { 0 };
                let initial_success = u.succeeded.then_some(u.attempted_at.as_str());
                let initial_failures: i64 = if u.succeeded { 0 } else { 1 };
                stmt.execute(params![
                    u.source,
                    u.attempted_at,
                    initial_success,
                    u.error.as_deref(),
                    initial_failures,
                    u.latest_published_at.as_deref(),
                    u.rows_last_cycle as i64,
                    ok_flag,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_source_statuses(&self) -> Result<Vec<SourceStatus>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT source, last_attempt_at, last_success_at, last_error,
                    consecutive_failures, latest_published_at, rows_last_cycle
             FROM source_status
             ORDER BY source ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(SourceStatus {
                    source: row.get(0)?,
                    last_attempt_at: row.get(1)?,
                    last_success_at: row.get(2)?,
                    last_error: row.get(3)?,
                    consecutive_failures: row.get(4)?,
                    latest_published_at: row.get(5)?,
                    rows_last_cycle: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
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

        if let Some(list) = filter.symbols {
            let symbols: Vec<_> = list.split(',').map(str::trim)
                .filter(|s| !s.is_empty()).map(str::to_uppercase).collect();
            if symbols.is_empty() {
                return Ok(Vec::new());
            }
            let placeholders = vec!["?"; symbols.len()].join(",");
            sql.push_str(&format!(" AND symbol IN ({placeholders})"));
            values.extend(symbols.into_iter().map(Value::Text));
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
            Some("oldest") => "ORDER BY published_at ASC, id ASC".to_string(),
            Some("importance") => format!(
                "ORDER BY CASE LOWER(importance) WHEN 'important' THEN 0 ELSE 1 END ASC, published_at {dir}, id {dir}"
            ),
            Some("category") => format!(
                "ORDER BY LOWER(category) ASC, published_at {dir}, id {dir}"
            ),
            _ => format!("ORDER BY published_at {dir}, id {dir}"),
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

    pub fn upsert_ipo_digests(&self, digests: &[IpoDigestRecord]) -> Result<usize> {
        if digests.is_empty() {
            return Ok(0);
        }
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "INSERT INTO ipo_digests (id, digest_type, event_date, title, summary, canonical_slug, company_name, board, metrics_json, source_url, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(id) DO UPDATE SET title=excluded.title, summary=excluded.summary, metrics_json=excluded.metrics_json, source_url=excluded.source_url",
        )?;
        let mut n = 0usize;
        for d in digests {
            let m_json = serde_json::to_string(&d.metrics).unwrap_or_else(|_| "{}".to_string());
            n += stmt.execute(params![
                d.id,
                d.digest_type,
                d.event_date,
                d.title,
                d.summary,
                d.canonical_slug,
                d.company_name,
                d.board,
                m_json,
                d.source_url,
                d.created_at
            ])?;
        }
        Ok(n)
    }

    pub fn query_ipo_digests(&self, digest_type: Option<&str>, limit: usize) -> Result<Vec<IpoDigestRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let sql = if digest_type.is_some() {
            "SELECT id, digest_type, event_date, title, summary, canonical_slug, company_name, board, metrics_json, source_url, created_at
             FROM ipo_digests WHERE UPPER(digest_type) = UPPER(?1) ORDER BY event_date DESC, created_at DESC LIMIT ?2"
        } else {
            "SELECT id, digest_type, event_date, title, summary, canonical_slug, company_name, board, metrics_json, source_url, created_at
             FROM ipo_digests ORDER BY event_date DESC, created_at DESC LIMIT ?1"
        };
        let mut stmt = conn.prepare(sql)?;
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<IpoDigestRecord> {
            let m_str: String = row.get(8)?;
            let metrics = serde_json::from_str(&m_str).unwrap_or_else(|_| serde_json::json!({}));
            Ok(IpoDigestRecord {
                id: row.get(0)?,
                digest_type: row.get(1)?,
                event_date: row.get(2)?,
                title: row.get(3)?,
                summary: row.get(4)?,
                canonical_slug: row.get(5)?,
                company_name: row.get(6)?,
                board: row.get(7)?,
                metrics,
                source_url: row.get(9)?,
                created_at: row.get(10)?,
            })
        };
        let rows = if let Some(dt) = digest_type {
            let out = stmt
                .query_map(params![dt, limit as i64], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out
        } else {
            let out = stmt
                .query_map(params![limit as i64], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out
        };
        Ok(rows)
    }

    pub fn query_ipo_rules(&self, limit: usize) -> Result<Vec<IpoRuleRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, title, stage, announced_date, effective_date, category, summary, source_url, changes_json, updated_at
             FROM ipo_rule_changes ORDER BY COALESCE(effective_date, announced_date) DESC LIMIT ?1",
        )?;
        let rows = stmt
            .query_map(params![limit as i64], |row| {
                let c_str: String = row.get(8)?;
                let changes = serde_json::from_str(&c_str).unwrap_or_else(|_| serde_json::json!([]));
                Ok(IpoRuleRecord {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    stage: row.get(2)?,
                    announced_date: row.get(3)?,
                    effective_date: row.get(4)?,
                    category: row.get(5)?,
                    summary: row.get(6)?,
                    source_url: row.get(7)?,
                    changes,
                    updated_at: row.get(9)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn upsert_ipo_filings(&self, filings: &[IpoFilingRecord]) -> Result<usize> {
        if filings.is_empty() {
            return Ok(0);
        }
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "INSERT INTO ipo_filings (id, company_name, filing_type, filed_date, title, url, board, fetched_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(id) DO UPDATE SET title=excluded.title, url=excluded.url, fetched_at=excluded.fetched_at",
        )?;
        let mut n = 0usize;
        for f in filings {
            n += stmt.execute(params![
                f.id,
                f.company_name,
                f.filing_type,
                f.filed_date,
                f.title,
                f.url,
                f.board,
                f.fetched_at
            ])?;
        }
        Ok(n)
    }

    pub fn query_ipo_filings(&self, q: Option<&str>, limit: usize) -> Result<Vec<IpoFilingRecord>> {
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<IpoFilingRecord> {
            Ok(IpoFilingRecord {
                id: row.get(0)?,
                company_name: row.get(1)?,
                filing_type: row.get(2)?,
                filed_date: row.get(3)?,
                title: row.get(4)?,
                url: row.get(5)?,
                board: row.get(6)?,
                fetched_at: row.get(7)?,
            })
        };
        let rows = if let Some(query) = q.filter(|s| !s.trim().is_empty()) {
            let pattern = format!("%{}%", query.trim().to_lowercase());
            let mut stmt = conn.prepare(
                "SELECT id, company_name, filing_type, filed_date, title, url, board, fetched_at
                 FROM ipo_filings WHERE LOWER(company_name) LIKE ?1 OR LOWER(title) LIKE ?1
                 ORDER BY filed_date DESC, fetched_at DESC LIMIT ?2",
            )?;
            let out = stmt
                .query_map(params![pattern, limit as i64], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, company_name, filing_type, filed_date, title, url, board, fetched_at
                 FROM ipo_filings ORDER BY filed_date DESC, fetched_at DESC LIMIT ?1",
            )?;
            let out = stmt
                .query_map(params![limit as i64], map_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out
        };
        Ok(rows)
    }

    pub fn query_news_for_ipo_slug(&self, slug: &str, limit: usize) -> Result<Vec<NewsRecord>> {
        let term = slug.replace('-', " ").trim().to_lowercase();
        if term.len() < 2 {
            return Ok(Vec::new());
        }
        let pattern = format!("%{term}%");
        let conn = self.conn.lock().expect("sqlite mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, url, symbol, isin, bse_code, source, category, importance, title, summary, published_at, fetched_at
             FROM news WHERE LOWER(title) LIKE ?1 OR LOWER(COALESCE(summary, '')) LIKE ?1
             ORDER BY published_at DESC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![pattern, limit as i64], |row| {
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
        let filtered = db.query_news(&NewsFilter {
            symbols: Some("infy,TCS"),
            limit: 1,
            ..Default::default()
        }).unwrap();
        assert_eq!(filtered[0].symbol.as_deref(), Some("TCS"));
        assert_eq!(db.insert_with_progress(&batch, &[("bse", "2026-11-25".into())]).unwrap(), (0, 0));
        assert_eq!(db.progress("bse").unwrap().as_deref(), Some("2026-11-25"));

        let imp = db
            .query_news(&NewsFilter {
                importance: Some("important"),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(imp.len(), 1);
        assert_eq!(imp[0].isin.as_deref(), Some("INE467B01029"));

        db.record_source_statuses(&[
            SourceHealthUpdate {
                source: "BSE".into(),
                attempted_at: "2026-12-26T10:00:00Z".into(),
                succeeded: true,
                error: None,
                rows_last_cycle: 10,
                latest_published_at: Some("2026-12-26T09:00:00Z".into()),
            },
            SourceHealthUpdate {
                source: "BSE".into(),
                attempted_at: "2026-12-26T10:15:00Z".into(),
                succeeded: false,
                error: Some("HTTP 403".into()),
                rows_last_cycle: 0,
                latest_published_at: None,
            },
        ])
        .unwrap();
        let statuses = db.load_source_statuses().unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].last_success_at.as_deref(), Some("2026-12-26T10:00:00Z"));
        assert_eq!(statuses[0].consecutive_failures, 1);
        assert_eq!(statuses[0].last_error.as_deref(), Some("HTTP 403"));
        assert_eq!(statuses[0].latest_published_at.as_deref(), Some("2026-12-26T09:00:00Z"));
    }
}
