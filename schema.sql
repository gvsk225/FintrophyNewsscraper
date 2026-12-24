CREATE TABLE IF NOT EXISTS news (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url TEXT NOT NULL UNIQUE,
    symbol TEXT,                  -- Nullable for general market/macro RSS
    source TEXT NOT NULL,         -- e.g., 'NSE', 'Moneycontrol', 'LiveMint'
    title TEXT NOT NULL,
    summary TEXT,                 -- Short excerpt only (<= 500 chars)
    published_at TEXT NOT NULL,   -- ISO-8601 UTC (YYYY-MM-DDTHH:MM:SSZ)
    fetched_at TEXT NOT NULL      -- ISO-8601 UTC
);

CREATE INDEX IF NOT EXISTS idx_news_published_at ON news(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_symbol_pub ON news(symbol, published_at DESC);
