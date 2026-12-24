#!/usr/bin/env bash
set -euo pipefail

DB_PATH="${DB_PATH:-/var/lib/news-scraper/news.db}"
MD_DB="${MOTHERDUCK_DB:-news_backup}"
DUCKDB_BIN="${DUCKDB_BIN:-/usr/local/bin/duckdb}"

if [[ -f /opt/news-scraper/.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source /opt/news-scraper/.env
  set +a
fi

if [[ -z "${MOTHERDUCK_TOKEN:-}" ]]; then
  echo "ERROR: MOTHERDUCK_TOKEN is not set" >&2
  exit 1
fi

if [[ ! -f "$DB_PATH" ]]; then
  echo "ERROR: SQLite DB not found at $DB_PATH" >&2
  exit 1
fi

ROW_COUNT="$(sqlite3 "$DB_PATH" "SELECT COUNT(*) FROM news;")"
if [[ "${ROW_COUNT:-0}" -eq 0 ]]; then
  echo "No rows in local SQLite DB; skipping MotherDuck sync."
  exit 0
fi

echo "Syncing ${ROW_COUNT} local rows into md:${MD_DB}..."

# Step 1: Push new rows to MotherDuck with strict memory/thread cap
"$DUCKDB_BIN" "md:${MD_DB}" <<SQL
SET memory_limit='256MB';
SET threads=1;
CREATE TABLE IF NOT EXISTS news (
    id BIGINT,
    url VARCHAR UNIQUE,
    symbol VARCHAR,
    source VARCHAR,
    title VARCHAR,
    summary VARCHAR,
    published_at VARCHAR,
    fetched_at VARCHAR
);
ATTACH '${DB_PATH}' AS sq (TYPE SQLITE, READ_ONLY);
INSERT INTO news
SELECT id, url, symbol, source, title, summary, published_at, fetched_at
FROM sq.news
WHERE url NOT IN (SELECT url FROM news);
SQL

# Step 2: Prune local SQLite to rolling 7-day window (only reached if Step 1 succeeded)
echo "MotherDuck sync succeeded. Pruning local SQLite (> 7 days)..."
sqlite3 "$DB_PATH" <<'SQL'
PRAGMA busy_timeout = 5000;
DELETE FROM news WHERE published_at < strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-7 days');
PRAGMA wal_checkpoint(TRUNCATE);
SQL

echo "Daily sync and prune complete."
